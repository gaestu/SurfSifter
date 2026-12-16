"""Every card lower than a page of the four card grids is in the report PDF (issue #212).

The report module Downloaded Images, the report module Images and the
appendices Image List and Download List print their pictures as cards in a
grid. With WeasyPrint 63 the PDF left out the last row of cards when the grid
went on from an earlier page and that row no longer fitted on the page, and
a long text without a break point (a file name, a domain, a date, an EXIF
line) widened the columns of the grid, so that cards lay beside the page
area. The templates now print every row of cards as a grid of its own,
with columns of equal width.

A card taller than a page is left out of the PDF. A card therefore shows its
texts of variable length only up to a budget (``reports.card_budget``): the
sources, the path of the copy, the URLs and the cache keys of Images and
Image List (``reports.image_sources``), the URL of Download List. The test
builds the cards with the budgets the modules use, and lays out the worst
cards of each template: every option on, a long name, the EXIF lines, the
notes under the lists, and texts of the widest letter whose lengths put the
line breaks at their worst, in English and German, and in the slow
selection also in DejaVu Sans, which a system without Arial and Liberation
Sans prints instead.

The count: the HTML of a real report (or of the appendix document) is laid
out with ``weasyprint.HTML(...).render()``; ``write_pdf()`` of that document
writes the pages laid out there. Every card element of the HTML must have
exactly one box on those pages, and the box must lie inside the page area. A
card left out has no box, a card split over two pages has two, and a card
beside or below the page lies outside the page area.

The cards are built as a real report has them: long file names, URLs and
EXIF lines, domains without a break point, cards of different heights, with
and without a thumbnail, the mark ``not verified`` and the sentence under
the grid (#198), and the options of the module that change a card. Five
positions put 0 to 600 px of content before the module, in English and
German reports, with the options in turn.

The full range (1 to 30 cards at five positions, for each template) takes
minutes and is marked ``slow``:
``poetry run pytest tests/reports/test_report_card_grid_pages.py -m slow --override-ini addopts= -q``.
The default selection lays out one report per template and language in
which, before the change, WeasyPrint 63 left out cards of the last row (the
cards are named at ``LOST_BEFORE``).

With columns of equal width a text longer than its column must not be cut
off at the edge of the card without a mark: a card with a value without a
break point in each of its texts must show no text beyond the left or right
edge of the card, or of a block in it that cuts what overflows it, except a
text cut with an ellipsis (``white-space: nowrap`` with
``text-overflow: ellipsis``: file name, hash, EXIF line). The path of Images
and the URL of Download List are no longer cut after two lines: they are
shown whole within the budget, or cut with "…" and listed in full after the
grid. Every report of the tests goes through both checks.
"""

from __future__ import annotations

import base64
import importlib.util
import io
import re
import sqlite3
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pytest
from jinja2 import FileSystemLoader
from PIL import Image

import reports
from reports.appendix.download_list.module import CARD_DOMAIN_CHARS, CARD_URL_CHARS
from reports.card_budget import card_text
from reports.image_sources import IMAGE_LIST_CARD, IMAGES_CARD, card_values
from reports.jinja_environment import report_environment
from reports.locales import get_translations

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("weasyprint") is None, reason="WeasyPrint not installed"
)

REPORTS_DIR = Path(reports.__file__).parent

# Template folder, class of a card, and whether it is an appendix module
TEMPLATES: Dict[str, Tuple[str, str, bool]] = {
    "downloaded_images": ("modules/downloaded_images", "download-card", False),
    "images": ("modules/images", "image-card", False),
    "image_list": ("appendix/image_list", "appendix-image-card", True),
    "download_list": ("appendix/download_list", "appendix-download-card", True),
}

# The options of each module (those of Images, Image List and Download List
# change a card); the positions take them in turn
OPTIONS: Dict[str, List[Dict[str, Any]]] = {
    "downloaded_images": [{"show_image_count": True}],
    "images": [
        {
            "include_filename": True, "include_sources": True, "include_filepath": True,
            "include_url": True, "include_cache_key": True, "show_image_count": True,
        },
        {
            "include_filename": False, "include_sources": False, "include_filepath": False,
            "include_url": False, "include_cache_key": False, "show_image_count": True,
        },
    ],
    "image_list": [
        {"include_filepath": True, "include_url": True, "include_cache_key": True},
        {"include_filepath": False, "include_url": False, "include_cache_key": False},
    ],
    "download_list": [
        {"include_url": True, "include_hash": True},
        {"include_url": False, "include_hash": False},
    ],
}

COUNTS = range(1, 31)

# The positions of the module: px of content before it, the language of the
# report and the options of the module (an index into OPTIONS)
POSITIONS: List[Tuple[int, str, int]] = [
    (0, "en", 0),
    (150, "de", 0),
    (300, "en", 1),
    (450, "de", 1),
    (600, "en", 0),
]

# A report per template and language in which WeasyPrint 63 left out cards
# of the last row (the cards named) with the templates before the change:
# (number of cards, position)
LOST_BEFORE: Dict[Tuple[str, str], Tuple[int, Tuple[int, str, int]]] = {
    ("downloaded_images", "en"): (8, POSITIONS[2]),  # 7, 8
    ("downloaded_images", "de"): (8, POSITIONS[1]),  # 7, 8
    ("images", "en"): (9, POSITIONS[0]),  # 7
    ("images", "de"): (12, POSITIONS[1]),  # 11
    ("image_list", "en"): (12, POSITIONS[0]),  # 10, 11, 12
    ("image_list", "de"): (12, POSITIONS[1]),  # 10, 11, 12
    ("download_list", "en"): (18, POSITIONS[4]),  # 16, 17, 18
    ("download_list", "de"): (24, POSITIONS[1]),  # 22, 23, 24
}


def _png(width: int, height: int, color: Tuple[int, int, int]) -> str:
    buffer = io.BytesIO()
    Image.new("RGB", (width, height), color).save(buffer, "PNG")
    return "data:image/png;base64," + base64.b64encode(buffer.getvalue()).decode("ascii")


THUMBNAILS = [_png(200, 120, (200, 80, 80)), _png(90, 200, (80, 160, 90)), _png(300, 300, (60, 90, 200))]

BUDGETS = {"images": IMAGES_CARD, "image_list": IMAGE_LIST_CARD}


def _with_card_values(key: str, row: Dict[str, Any], sources: List[str], options: Dict[str, Any]) -> None:
    """Give an image row what its card shows, as the module gives it (#212)."""
    if key == "images":
        include = (
            options.get("include_sources", True), options.get("include_filepath", False),
            options.get("include_url", False), options.get("include_cache_key", False),
        )
    else:
        include = (
            True, options.get("include_filepath", False),
            options.get("include_url", False), options.get("include_cache_key", False),
        )
    row.update(card_values(
        BUDGETS[key],
        sources if include[0] else [],
        row["rel_path"] if include[1] else "",
        row["urls"] if include[2] else [],
        row["cache_keys"] if include[3] else [],
        exif_lines=len(row["exif_display"]),
    ))
    if key == "images":
        row["sources"] = sources if include[0] else []
    else:
        row["found_by"] = sources


def _with_card_url(row: Dict[str, Any], options: Dict[str, Any]) -> None:
    """Give a Download List row what its card shows of the URL and the domain, as the module gives it (#212)."""
    if options.get("include_url", True):
        row["card_url"], row["url_cut"] = card_text(row["url"] or "", CARD_URL_CHARS)
    else:
        row["card_url"], row["url_cut"] = "", False
    row["card_domain"], row["domain_cut"] = card_text(row["domain"] or "", CARD_DOMAIN_CHARS)


def _rows(key: str, count: int, options: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """The cards of a module, of different heights, as a real report has them."""
    options = options or {}
    rows = []
    for number in range(1, count + 1):
        # Long names without a space, long URLs, long EXIF lines and domains
        # without a break point, some values missing
        name = f"card{number:03d}_" + ("longname_" * 12)[: (number * 17) % 110] + ".jpg"
        url = (
            f"https://cdn{number}.example.com/" + "path/segment/" * ((number * 7) % 15)
            + f"image{number}.jpg?q=" + "a" * ((number * 13) % 160)
        )
        thumbnail = THUMBNAILS[number % 3] if number % 4 else None
        row: Dict[str, Any] = {
            "id": number,
            "filename": name,
            "md5": f"{number:032x}",
            "sha256": f"{number:064x}",
        }
        if key in ("downloaded_images", "download_list"):
            row.update(
                url=url if number % 7 != 3 else "",
                domain=(
                    "" if number % 6 == 1
                    else f"img{'k' * 44}.example{number}.com" if number % 4 == 2
                    else f"cdn{number}.example.com"
                ),
                size_bytes=1000 * number,
                size_display=f"{number} KB",
                downloaded_at=f"0{1 + number % 9}.01.2024 10:00:{number % 60:02d}",
                width=40,
                height=30,
                tls_not_verified=number % 5 == 2,
            )
            if key == "download_list":
                _with_card_url(row, options)
        else:
            sources = [
                f"/Users/user/AppData/Local/{'folder/' * ((number + line) % 6)}cache_{line}/{name}"
                for line in range((number * 3) % 14)
            ]
            row.update(
                rel_path=f"carved/{'sub/' * ((number * 5) % 9)}{name}",
                timestamp=f"0{1 + number % 9}.01.2024 10:00:{number % 60:02d}",
                size_bytes=100 * number,
                exif_display=(
                    ["Camera: " + "Maker" * 40] if number % 5 == 0
                    else ["Taken: 2024:01:01 10:00:00", "Camera: Maker", "Model: X"][: number % 4]
                ),
                urls=[f"{url}&n={line}" for line in range((number * 5) % 7)],
                cache_keys=[f"1/0/_dk_https://example.com {url}&k={line}" for line in range((number * 3) % 4)],
                partition_label=f"Partition {number % 3 + 1}" if number % 2 else "",
            )
            _with_card_values(key, row, sources, options)
            row["timestamp_label"] = "Cache entry time"
        row["thumbnail_b64" if key in ("downloaded_images", "images") else "thumbnail_src"] = thumbnail
        rows.append(row)
    return rows


def _module_html(
    key: str, count: int, locale: str, options: Dict[str, Any], template_dir: Path,
    rows: Optional[List[Dict[str, Any]]] = None,
) -> str:
    """The HTML of the module, rendered from its template as the module renders it."""
    translations = get_translations(locale)
    images = rows if rows is not None else _rows(key, count, options)
    context: Dict[str, Any] = {
        "images": images,
        "t": translations,
        "locale": locale,
        "shown_count": count,
        "total_count": count,
        **options,
    }
    if key in ("downloaded_images", "download_list"):
        context["any_tls_not_verified"] = any(image["tls_not_verified"] for image in images)
    if key == "images":
        context.setdefault("include_sources", True)
    if key == "downloaded_images":
        context.update(section_title="Downloaded Images", section_description="Pictures downloaded from the URLs.")
    if key == "images":
        context.update(title="Images", show_description=True, auto_description="Images found on the evidence.")
    environment = report_environment(FileSystemLoader(str(template_dir)))
    return environment.get_template("template.html").render(**context)


def _report_html(
    key: str, count: int, position: Tuple[int, str, int], template_dir: Path,
    rows: Optional[List[Dict[str, Any]]] = None,
) -> str:
    """A report (or appendix document) with the module at ``position``."""
    from reports.generator import ReportBuilder

    offset, locale, option = position
    options = OPTIONS[key][option % len(OPTIONS[key])]
    module_html = f'<div style="height: {offset}px"></div>' + _module_html(
        key, count, locale, options, template_dir, rows
    )
    conn = sqlite3.connect(":memory:")
    try:
        builder = ReportBuilder(conn, 1, locale=locale)
        builder.set_title("Report")
        if TEMPLATES[key][2]:
            builder.get_data().appendix_modules.append(
                {"module_id": key, "config": {}, "title": "Appendix", "rendered_html": module_html}
            )
            return builder.render_appendix_html(renderer="weasyprint")
        builder.add_section("Section", modules=[{"title": "Module", "rendered_html": module_html}])
        return builder.render_report_html()
    finally:
        conn.close()


def _in_font(html: str, family: str) -> str:
    """``html`` with every font that is not monospace replaced by ``family``."""
    return re.sub(r"font-family:(?![^;}]*monospace)[^;}]*", f'font-family: "{family}"', html)


def _layout(html: str, pdf_path: Optional[Path] = None) -> Tuple[Any, Any]:
    """The source and the document WeasyPrint lays out for the PDF of ``html``."""
    import weasyprint

    from reports.generator import TEMPLATES_DIR

    source = weasyprint.HTML(string=html, base_url=str(TEMPLATES_DIR))
    document = source.render()
    if pdf_path is not None:
        document.write_pdf(str(pdf_path))
    return source, document


def _cards_not_held(source: Any, document: Any, card_class: str) -> List[str]:
    cards = [
        element for element in source.etree_element.iter()
        if card_class in (element.get("class") or "").split()
    ]
    boxes: Dict[int, List[Tuple[int, Any, Tuple[float, float, float, float]]]] = {id(card): [] for card in cards}
    for page_number, page in enumerate(document.pages, start=1):
        page_box = page._page_box
        area = (
            page_box.content_box_x(), page_box.content_box_y(),
            page_box.content_box_x() + page_box.width, page_box.content_box_y() + page_box.height,
        )

        def walk(box: Any) -> None:
            element = getattr(box, "element", None)
            if element is not None and id(element) in boxes:
                # The box of the card; boxes inside it have the same element
                boxes[id(element)].append((page_number, box, area))
                return
            for child in getattr(box, "children", None) or []:
                walk(child)

        walk(page_box)

    missing = []
    for number, card in enumerate(cards, start=1):
        placed = boxes[id(card)]
        if not placed:
            missing.append(f"card {number}: not on any page")
            continue
        if len(placed) > 1:
            missing.append(f"card {number}: on pages {[page for page, _, _ in placed]}")
            continue
        page_number, box, (left, top, right, bottom) = placed[0]
        x, y = box.position_x, box.position_y
        width, height = box.margin_width(), box.margin_height()
        if x < left - 0.5 or y < top - 0.5 or x + width > right + 0.5 or y + height > bottom + 0.5:
            missing.append(
                f"card {number}: outside the page area on page {page_number} "
                f"({x:.0f}, {y:.0f}, {x + width:.0f}, {y + height:.0f})"
            )
    if len(cards) == 0:
        missing.append("no card in the HTML")
    return missing


def _texts_cut_off(document: Any, card_class: str) -> List[str]:
    from weasyprint.formatting_structure import boxes

    def classes(box: Any) -> str:
        element = getattr(box, "element", None)
        return (element.get("class") or "") if element is not None else ""

    cut_off: List[str] = []

    def walk_card(number: int, box: Any, clip: Tuple[float, float], element_class: str, line: Any) -> None:
        if isinstance(box, boxes.LineBox):
            line = box
        elif isinstance(box, boxes.BlockContainerBox):
            # A block that does not show what overflows it cuts its texts off
            # at its padding box
            if box.style["overflow"] != "visible":
                left = box.padding_box_x()
                clip = (max(clip[0], left), min(clip[1], left + box.padding_width()))
        element_class = classes(box) or element_class
        if isinstance(box, boxes.TextBox) and box.text.strip():
            if box.position_x < clip[0] - 0.5 or box.position_x + box.width > clip[1] + 0.5:
                # The line of a block with text-overflow: ellipsis ends with "…"
                if line is None or line.text_overflow != "ellipsis":
                    cut_off.append(f"card {number}: {element_class} {box.text[:24]!r}… cut off without a mark")
        for child in getattr(box, "children", None) or []:
            walk_card(number, child, clip, element_class, line)

    number = 0

    def walk(box: Any) -> None:
        nonlocal number
        if isinstance(box, boxes.BlockContainerBox) and card_class in classes(box).split():
            number += 1
            left = box.padding_box_x()
            walk_card(number, box, (left, left + box.padding_width()), card_class, None)
            return
        for child in getattr(box, "children", None) or []:
            walk(child)

    for page in document.pages:
        walk(page._page_box)
    return cut_off


def cards_not_in_pdf(html: str, card_class: str, pdf_path: Optional[Path] = None) -> List[str]:
    """
    The cards of ``html`` that the PDF does not hold whole, as texts.

    A card is held when its element has exactly one box on the pages laid out
    for the PDF and the box lies inside the page area.
    """
    source, document = _layout(html, pdf_path)
    return _cards_not_held(source, document, card_class)


def texts_cut_off_in_cards(html: str, card_class: str) -> List[str]:
    """
    The texts of the cards of ``html`` that are cut off without a mark.

    A text is cut off when a box of it on the pages laid out for the PDF lies
    beyond the padding box of the card, or of a block inside the card that
    does not show what overflows it, and its line does not end with an
    ellipsis. Only the left and right edges are compared: a text cut at the
    bottom by a max-height is not found.
    """
    return _texts_cut_off(_layout(html)[1], card_class)


def card_faults(html: str, card_class: str, pdf_path: Optional[Path] = None) -> List[str]:
    """The cards not held whole and the texts cut off without a mark, from one layout."""
    source, document = _layout(html, pdf_path)
    return _cards_not_held(source, document, card_class) + _texts_cut_off(document, card_class)


def _long_text_rows(key: str) -> List[Dict[str, Any]]:
    """Three cards with a value without a break point in each text the data fills, except the MD5."""
    rows = _rows(key, 3)
    for number, row in enumerate(rows, start=1):
        def long(name: str) -> str:
            return f"{name}{number}_" + "x" * 90

        row.update(filename=long("filename"), thumbnail_b64=None, thumbnail_src=None)
        if key in ("downloaded_images", "download_list"):
            row.update(
                url=long("url"), domain=long("domain"), downloaded_at=long("date"),
                size_display=long("size"), tls_not_verified=number == 1,
            )
            if key == "download_list":
                _with_card_url(row, OPTIONS[key][0])
        else:
            sources = [long("source"), "File system: /a.jpg", "File system: /b.jpg"]
            row.update(
                timestamp=long("timestamp"), partition_label=long("partition"),
                exif_display=["Camera: " + long("exif")], rel_path=long("path"),
                urls=[long("url")], cache_keys=[long("cachekey")],
            )
            _with_card_values(key, row, sources, OPTIONS[key][0])
            if key == "image_list":
                row["timestamp_label"] = long("label")
    return rows


# Lengths of the texts of the worst cards: one, two or three lines of the
# letter W and a character more, so that the last line of an entry is nearly
# empty, in the fonts and columns of the templates (the tallest cards of the
# measurement had texts of these lengths)
WORST_LENGTHS = (1, 2, 18, 19, 20, 21, 22, 23, 24, 25, 26, 38, 40, 41, 42, 43, 44, 45, 46, 47, 62, 63, 64, 65, 66, 67)
FEW_LENGTHS = (1, 21, 42, 64)


def _w(length: int) -> str:
    return "W" * length


def _worst_values(lengths: Tuple[int, ...], mixed: int) -> List[Tuple[List[str], str, List[str], List[str]]]:
    """
    Sources, path, URLs and cache keys of the worst image cards.

    For each length: every list of that length, with a path of that length or
    one far too long; the URLs or the cache keys alone after a source and a
    path of one letter; and no source. Then ``mixed`` cards whose lists mix
    lengths, drawn with a fixed seed.
    """
    import random

    values = []
    for n in lengths:
        values += [
            ([_w(n)] * 15, _w(n), [_w(n)] * 30, [_w(n)] * 30),
            ([_w(n)] * 15, _w(3000), [_w(n)] * 30, [_w(n)] * 30),
            (["W"], "W", [_w(n)] * 30, [_w(3000)]),
            (["W"], "W", [_w(3000)], [_w(n)] * 30),
            ([], "", ["W"] * 2 + [_w(n)] * 30, [_w(n)] * 30),
        ]
    draw = random.Random(1)

    def mix(*parts: Tuple[int, int]) -> List[str]:
        return [_w(n) for n, count in parts for _ in range(count)]

    for _ in range(mixed):
        sources = mix((draw.choice(lengths), draw.randint(0, 10)), (draw.choice(lengths), 15))
        urls = mix((draw.choice(lengths), draw.randint(0, 6)), (draw.choice(lengths), draw.randint(0, 6)), (draw.choice(lengths), 30))
        keys = mix((draw.choice(lengths), draw.randint(0, 6)), (draw.choice(lengths), 30))
        path = _w(draw.choice([1, 21, 42, 3000]))
        values.append((draw.choice([sources, ["W"], []]), path, draw.choice([urls, []]), draw.choice([keys, []])))
    return values


def _worst_rows(key: str, exif_lines: int, lengths: Tuple[int, ...] = WORST_LENGTHS, mixed: int = 80) -> List[Dict[str, Any]]:
    """
    Cards as tall as the budget lets them be, with every option of the module on.

    Every text of variable length is of the letter W, the widest letter
    (``_worst_values``; for Download List URLs and domains of several
    lengths). The other texts are as long as their lines allow: a name and
    EXIF lines cut with "…", a partition line of two lines, the notes under
    each list.
    """
    if key == "download_list":
        values: List[Any] = [(_w(n), _w(d)) for n in (1, 500, 1000, 1200, 1300, 1400, 2000) for d in (10, 100, 150, 190, 200, 300)]
    else:
        values = _worst_values(lengths, mixed)
    rows = _rows(key, len(values))
    worst = []
    for row, value in zip(rows, values):
        row = dict(row)
        row.update(
            filename="F" * 200, md5="f" * 32, thumbnail_b64=THUMBNAILS[2], thumbnail_src=THUMBNAILS[2],
            timestamp="31.12.2024 23:59:59",
        )
        if key == "download_list":
            url, domain = value
            row.update(
                url=url, domain=domain, downloaded_at="31.12.2024 23:59:59",
                size_display="1023.9 MB", tls_not_verified=True,
            )
            _with_card_url(row, OPTIONS[key][0])
        else:
            sources, path, urls, cache_keys = value
            row.update(
                partition_label="1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, Not recorded",
                exif_display=[f"{label}: " + "W" * 80 for label in ("Taken", "Camera", "Model", "GPS Lat", "GPS Lon")][:exif_lines],
                rel_path=path, urls=urls, cache_keys=cache_keys,
                # The widest label of the kind of a time (#193)
                timestamp_label="Änderungszeit der Datei",
            )
            _with_card_values(key, row, sources, OPTIONS[key][0])
        worst.append(row)
    return worst


# The worst cards of each template: (key, number of EXIF lines)
WORST_CARDS = [("images", 0), ("images", 5), ("image_list", 5), ("download_list", 0)]


def _template_dir(key: str) -> Path:
    return REPORTS_DIR / TEMPLATES[key][0]


@pytest.mark.parametrize("key, locale", sorted(LOST_BEFORE))
def test_a_report_that_lost_cards_holds_every_card(key, locale, tmp_path):
    count, position = LOST_BEFORE[(key, locale)]
    html = _report_html(key, count, position, _template_dir(key))

    assert html.count(f'<div class="{TEMPLATES[key][1]}" ') == count
    assert card_faults(html, TEMPLATES[key][1], tmp_path / "report.pdf") == []
    assert (tmp_path / "report.pdf").stat().st_size > 0


@pytest.mark.parametrize("key, locale", sorted(LOST_BEFORE))
def test_a_long_text_in_a_card_is_not_cut_off_without_a_mark(key, locale):
    rows = _long_text_rows(key)
    html = _report_html(key, len(rows), (0, locale, 0), _template_dir(key), rows)

    assert html.count(f'<div class="{TEMPLATES[key][1]}" ') == len(rows)
    assert card_faults(html, TEMPLATES[key][1]) == []


@pytest.mark.parametrize("locale", ["en", "de"])
@pytest.mark.parametrize("key, exif_lines", WORST_CARDS)
def test_a_card_at_its_budget_is_lower_than_a_page(key, exif_lines, locale):
    rows = _worst_rows(key, exif_lines, FEW_LENGTHS, mixed=6)
    html = _report_html(key, len(rows), (0, locale, 0), _template_dir(key), rows)

    assert html.count(f'<div class="{TEMPLATES[key][1]}" ') == len(rows)
    assert card_faults(html, TEMPLATES[key][1]) == []


@pytest.mark.slow
@pytest.mark.parametrize("font", ["Liberation Sans", "DejaVu Sans"])
@pytest.mark.parametrize("locale", ["en", "de"])
@pytest.mark.parametrize("key, exif_lines", WORST_CARDS + [("images", 2), ("image_list", 0)])
def test_every_card_at_its_budget_is_lower_than_a_page(key, exif_lines, locale, font):
    rows = _worst_rows(key, exif_lines)
    html = _in_font(_report_html(key, len(rows), (0, locale, 0), _template_dir(key), rows), font)

    assert card_faults(html, TEMPLATES[key][1]) == []


@pytest.mark.slow
@pytest.mark.parametrize("key", list(TEMPLATES))
def test_every_card_is_in_the_pdf(key):
    lost = {}
    for position in POSITIONS:
        for count in COUNTS:
            missing = card_faults(_report_html(key, count, position, _template_dir(key)), TEMPLATES[key][1])
            if missing:
                lost[(count, position)] = missing
    assert lost == {}
