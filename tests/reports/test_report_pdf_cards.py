"""A card that a report PDF does not hold whole is named in the PDF (issue #212).

WeasyPrint leaves out a card of an image or download grid that is taller
than a page. The budget of a card keeps it lower than a page for the texts
and fonts it was measured with; for any other text the report checks the
pages laid out before it writes the PDF, and names every card that is not
held whole in a notice at the end of the PDF. The tests make a card too tall
with a fixed height, so that they do not depend on the fonts installed.
"""

from __future__ import annotations

import importlib.util
import logging
import sqlite3
from typing import Any, List

import pytest

from reports.pdf_cards import cards_not_printed, with_notice

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("weasyprint") is None, reason="WeasyPrint not installed"
)

TALL = 'style="height: 3000px; overflow: hidden; page-break-inside: avoid"'


def _card(name: str, md5: str = "", tall: bool = False) -> str:
    style = TALL if tall else 'style="height: 100px; page-break-inside: avoid"'
    return f'<div class="image-card" data-card-name="{name}" data-card-md5="{md5}" {style}>{name}</div>'


def _report(cards: str, locale: str = "en") -> str:
    from reports.generator import ReportBuilder

    conn = sqlite3.connect(":memory:")
    try:
        builder = ReportBuilder(conn, 1, locale=locale)
        builder.set_title("Report")
        builder.add_section("Section", modules=[{"title": "Images", "rendered_html": cards}])
        return builder.render_report_html()
    finally:
        conn.close()


def _texts(document: Any) -> str:
    from weasyprint.formatting_structure import boxes

    found: List[str] = []
    for page in document.pages:
        stack = [page._page_box]
        while stack:
            box = stack.pop()
            if isinstance(box, boxes.TextBox):
                found.append(box.text)
            stack.extend(getattr(box, "children", None) or [])
    return " ".join(found)


def _layout(html: str):
    import weasyprint

    from reports.generator import ReportGenerator

    return ReportGenerator._layout_with_every_card_named(weasyprint, html)


def test_a_card_taller_than_a_page_is_found():
    import weasyprint

    source = weasyprint.HTML(string=_report(_card("a.jpg") + _card("big.jpg", "ab" * 16, tall=True) + _card("c.jpg")))

    assert cards_not_printed(source, source.render()) == [("big.jpg", "ab" * 16)]


def test_cards_that_fit_are_not_found():
    import weasyprint

    source = weasyprint.HTML(string=_report("".join(_card(f"{n}.jpg") for n in range(20))))

    assert cards_not_printed(source, source.render()) == []


@pytest.mark.parametrize("locale, title", [("en", "Pictures not printed in full"), ("de", "Nicht vollständig gedruckte Bilder")])
def test_the_pdf_names_a_card_it_does_not_hold(locale, title, caplog):
    html = _report(_card("a.jpg") + _card("big.jpg", "ab" * 16, tall=True), locale)

    with caplog.at_level(logging.WARNING):
        document = _layout(html)

    text = _texts(document)
    assert title in text
    assert f"big.jpg (MD5: {'ab' * 16})" in text
    assert "1 picture card(s) did not fit on a page" in caplog.text


def test_a_report_whose_cards_fit_has_no_notice_and_is_laid_out_once(monkeypatch):
    import weasyprint

    calls = []
    original = weasyprint.HTML

    def counting(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(weasyprint, "HTML", counting)
    document = _layout(_report(_card("a.jpg") + _card("b.jpg")))

    assert len(calls) == 1
    assert "Pictures not printed in full" not in _texts(document)


def test_generate_pdf_writes_the_notice(tmp_path, caplog):
    from reports.generator import ReportGenerator

    path = tmp_path / "report.pdf"
    with caplog.at_level(logging.WARNING):
        assert ReportGenerator().generate_pdf(_report(_card("big.jpg", tall=True)), path)

    assert path.stat().st_size > 0
    assert "named at the end of the PDF: big.jpg" in caplog.text


def test_the_pdf_is_written_when_the_check_fails(monkeypatch, caplog):
    import reports.generator as generator

    def broken(source, document):
        raise AttributeError("_page_box")

    monkeypatch.setattr(generator, "cards_not_printed", broken)
    with caplog.at_level(logging.WARNING):
        document = _layout(_report(_card("a.jpg")))

    assert document.pages
    assert "The cards of the PDF could not be checked" in caplog.text


def test_the_notice_shows_a_name_as_text():
    notice = with_notice("<html><body></body></html>", [("<b>x</b>\u202e.jpg", "")], {})

    assert "&lt;b&gt;x&lt;/b&gt;" in notice
    assert "\u202e" not in notice
    assert notice.endswith("</ul></section></body></html>")
