"""The mark of a download made without TLS certificate verification (issue #198).

The report module Downloaded Images and the appendix Download List print
``not verified`` (``nicht geprüft``) for a download whose run did not
verify TLS certificates (``downloads.tls_verified = 0``), beside the URL
(Downloaded Images) or on a line under it (Download List, in the place of
the URL when Include URL is off), and the
sentence of the Download Audit Log appendix once when a printed image has
the mark. A verified download and one without a value (written before #183)
have no mark, and a report without a marked image has no trace of it.
"""

from __future__ import annotations

import html as html_lib
import importlib.util
import re
import sqlite3
from pathlib import Path
from typing import Generator, Optional

import pytest
from PIL import Image

from reports.appendix import AppendixDownloadListModule
from reports.locales import get_translations
from reports.modules.downloaded_images import DownloadedImagesModule

MARK = {"en": "not verified", "de": "nicht geprüft"}
NOTE = {
    "en": "Downloads marked 'not verified' were made without checking the TLS certificate of the server.",
    "de": 'Downloads mit dem Vermerk "nicht geprüft" wurden ohne Prüfung des TLS-Zertifikats des Servers gemacht.',
}
# The element of the mark in each module
MARK_ELEMENT = {
    "downloaded_images": re.compile(r'<span class="tls-not-verified"[^>]*>([^<]*)</span>'),
    "download_list": re.compile(r'<div class="appendix-download-tls"[^>]*>([^<]*)</div>'),
}
MODULES = {
    "downloaded_images": DownloadedImagesModule,
    "download_list": AppendixDownloadListModule,
}
LOCALES = ["en", "de"]

# Three completed image downloads, oldest first: not verified, verified,
# and one written before the column existed
ROWS = [
    (1, "https://unverified.example/one.jpg", "unverified.example", "one.jpg", 0),
    (2, "https://verified.example/two.jpg", "verified.example", "two.jpg", 1),
    (3, "https://older.example/three.jpg", "older.example", "three.jpg", None),
]


@pytest.fixture
def case_folder(tmp_path: Path) -> Path:
    """A case folder with the downloaded files, so the reports embed thumbnails."""
    folder = tmp_path / "case"
    downloads = folder / "evidences" / "ev" / "_downloads" / "downloads"
    downloads.mkdir(parents=True)
    for number, _url, _domain, filename, _tls in ROWS:
        Image.new("RGB", (40 + number, 30), (40 * number, 90, 140)).save(downloads / filename, "JPEG")
    return folder


@pytest.fixture
def db() -> Generator[sqlite3.Connection, None, None]:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE downloads (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            evidence_id INTEGER NOT NULL,
            url TEXT, domain TEXT, filename TEXT, dest_path TEXT,
            md5 TEXT, sha256 TEXT, size_bytes INTEGER, completed_at_utc TEXT,
            width INTEGER, height INTEGER, file_type TEXT, status TEXT,
            tls_verified INTEGER
        );
        CREATE TABLE tags (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL);
        CREATE TABLE tag_associations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            evidence_id INTEGER NOT NULL,
            tag_id INTEGER NOT NULL,
            artifact_type TEXT NOT NULL,
            artifact_id INTEGER NOT NULL
        );
        """
    )
    for number, url, domain, filename, tls in ROWS:
        conn.execute(
            """
            INSERT INTO downloads
                (id, evidence_id, url, domain, filename, dest_path, md5, sha256, size_bytes,
                 completed_at_utc, width, height, file_type, status, tls_verified)
            VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, 40, 30, 'image', 'completed', ?)
            """,
            (
                number, url, domain, filename, f"downloads/{filename}",
                f"{number:032x}", f"{number:064x}", 1000 * number,
                f"2024-01-0{number}T10:00:00", tls,
            ),
        )
    conn.commit()
    yield conn
    conn.close()


def _render(module_key: str, db, locale: str, case_folder: Optional[Path] = None, **overrides) -> str:
    config = {
        "_locale": locale,
        "_translations": get_translations(locale),
        "_date_format": "eu",
        "sort_by": "date_asc",
        **overrides,
    }
    if case_folder is not None:
        config["_case_folder"] = case_folder
        config["_evidence_label"] = "EV"
    return MODULES[module_key]().render(db, 1, config)


def _marks(module_key: str, html: str) -> list:
    return MARK_ELEMENT[module_key].findall(html)


def _cards(module_key: str, html: str) -> list:
    """The text of each image card, in order."""
    card = "download-card" if module_key == "downloaded_images" else "appendix-download-card"
    return html.split(f'<div class="{card}" ')[1:]


@pytest.mark.parametrize("locale", LOCALES)
@pytest.mark.parametrize("module_key", list(MODULES))
def test_an_unverified_download_is_marked_with_the_sentence(db, module_key, locale):
    html = _render(module_key, db, locale)

    assert _marks(module_key, html) == [MARK[locale]]
    # The mark is on the card of the unverified download, beside its URL
    cards = _cards(module_key, html)
    assert len(cards) == 3
    first = cards[0]
    assert "https://unverified.example/one.jpg" in first
    assert _marks(module_key, first) == [MARK[locale]]
    assert first.index("https://unverified.example/one.jpg") < first.index(MARK[locale])
    # The last card runs on to the end of the output, the sentence included
    assert _marks(module_key, cards[1]) == [] and _marks(module_key, cards[2]) == []
    # The sentence once, after the images
    shown = html_lib.unescape(html)
    assert shown.count(NOTE[locale]) == 1
    assert shown.index(NOTE[locale]) > shown.index("three.jpg")


# tls_verified of the rows 1, 2 and 3 in reports without an unverified download
WITHOUT_UNVERIFIED = {
    "every_row_verified": (1, 1, 1),
    "every_row_no_value": (None, None, None),
    "verified_and_no_value_mixed": (1, 1, None),
}


def _set_tls(db, values) -> None:
    for number, value in enumerate(values, 1):
        db.execute("UPDATE downloads SET tls_verified = ? WHERE id = ?", (value, number))


@pytest.mark.parametrize("locale", LOCALES)
@pytest.mark.parametrize("module_key", list(MODULES))
@pytest.mark.parametrize("values", list(WITHOUT_UNVERIFIED.values()), ids=list(WITHOUT_UNVERIFIED))
def test_no_mark_and_no_sentence_without_an_unverified_download(db, module_key, locale, values):
    _set_tls(db, values)

    html = _render(module_key, db, locale)

    assert _marks(module_key, html) == []
    assert MARK[locale] not in html
    assert NOTE[locale] not in html_lib.unescape(html)
    # No element of the mark or of the sentence is left, also not an empty one
    assert "tls" not in html.lower()


@pytest.mark.parametrize("locale", LOCALES)
@pytest.mark.parametrize("module_key", list(MODULES))
def test_verified_and_no_value_print_the_same_without_a_mark(db, module_key, locale):
    _set_tls(db, WITHOUT_UNVERIFIED["every_row_verified"])
    verified = _render(module_key, db, locale)
    _set_tls(db, WITHOUT_UNVERIFIED["every_row_no_value"])
    no_value = _render(module_key, db, locale)

    assert no_value == verified
    assert _marks(module_key, verified) == []
    assert "tls" not in verified.lower()


@pytest.mark.parametrize("locale", LOCALES)
def test_download_list_marks_without_the_url(db, locale):
    """With Include URL off the mark stands on its own line in the place of the URL."""
    html = _render("download_list", db, locale, include_url=False)

    assert "https://unverified.example/one.jpg" not in html
    assert _marks("download_list", html) == [MARK[locale]]
    first = _cards("download_list", html)[0]
    assert first.index("one.jpg") < first.index(MARK[locale]) < first.index("unverified.example")
    assert html_lib.unescape(html).count(NOTE[locale]) == 1


@pytest.mark.parametrize("locale", LOCALES)
def test_download_list_marks_with_the_url(db, locale):
    html = _render("download_list", db, locale, include_url=True)

    first = _cards("download_list", html)[0]
    url_line = first.index('<div class="appendix-download-url"')
    assert url_line < first.index(MARK[locale]) < first.index('<div class="appendix-download-domain">')


@pytest.mark.parametrize("module_key", list(MODULES))
def test_a_filter_without_the_unverified_download_leaves_out_the_sentence(db, module_key):
    """A filter that leaves out the unverified download leaves out the sentence."""
    html = _render(module_key, db, "en", domain_filter="verified.example")

    assert len(_cards(module_key, html)) == 1
    assert _marks(module_key, html) == []
    assert "tls" not in html.lower()


def test_downloaded_images_limit_leaves_out_the_sentence(db):
    """Only the images the module prints count: the unverified one is cut by the limit."""
    for number in range(4, 13):
        db.execute(
            "INSERT INTO downloads (id, evidence_id, url, domain, filename, completed_at_utc, "
            "file_type, status, tls_verified) VALUES (?, 1, ?, 'more.example', ?, ?, 'image', 'completed', 1)",
            (number, f"https://more.example/{number}.jpg", f"{number}.jpg", f"2024-02-{number:02d}T10:00:00"),
        )

    html = _render("downloaded_images", db, "en", sort_by="date_desc", limit="9")

    assert len(_cards("downloaded_images", html)) == 9
    # The unverified download is the oldest: the limit cuts it
    assert "unverified.example" not in html
    assert "tls" not in html.lower()
    # Without the limit it is printed with the sentence
    assert NOTE["en"] in html_lib.unescape(_render("downloaded_images", db, "en", sort_by="date_desc"))


@pytest.mark.parametrize("locale", LOCALES)
@pytest.mark.parametrize("module_key", list(MODULES))
def test_a_report_made_twice_has_the_same_text(db, case_folder, module_key, locale):
    first = _render(module_key, db, locale, case_folder)
    second = _render(module_key, db, locale, case_folder)

    assert "data:image/jpeg;base64," in first
    assert _marks(module_key, first) == [MARK[locale]]
    assert second == first


@pytest.mark.skipif(importlib.util.find_spec("weasyprint") is None, reason="WeasyPrint not installed")
@pytest.mark.parametrize("locale", LOCALES)
@pytest.mark.parametrize("module_key", list(MODULES))
def test_the_mark_and_the_sentence_are_in_the_pdf(db, module_key, locale):
    """The text WeasyPrint lays out on the pages of the PDF."""
    import weasyprint

    from reports.generator import TEMPLATES_DIR, ReportBuilder

    html = _render(module_key, db, locale)
    builder = ReportBuilder(db, 1)
    builder.set_title("Test")
    builder.add_section("Downloads", modules=[{"title": "Downloaded Images", "rendered_html": html}])
    document = weasyprint.HTML(string=builder.render_report_html(), base_url=str(TEMPLATES_DIR)).render()

    texts: list = []

    def walk(box) -> None:
        text = getattr(box, "text", None)
        if isinstance(text, str):
            texts.append(text)
        for child in getattr(box, "children", None) or []:
            walk(child)

    for page in document.pages:
        walk(page._page_box)
    laid_out = " ".join(" ".join(texts).split())

    assert f" {MARK[locale]} " in f" {laid_out} "
    assert NOTE[locale] in laid_out
