"""The mark of a screenshot whose page was opened although its certificate is not trusted (issue #184).

The report module Screenshots prints "Certificate not verified" ("Zertifikat
nicht geprüft") with one sentence for a screenshot with
``screenshots.tls_verified = 0``. A screenshot of a verified page (1) and
one without a value (an http page, an upload, a row written before the
column) have no mark, and a report without a marked screenshot has no trace
of it.
"""
from __future__ import annotations

import re
import sqlite3

import pytest

from core.database.helpers import insert_screenshot
from reports.locales import get_translations
from reports.modules.screenshots import ScreenshotsModule

MARK = {"en": "Certificate not verified", "de": "Zertifikat nicht geprüft"}
NOTE = {
    "en": "The page was opened although its TLS certificate is not trusted. "
          "It may not come from the host in the URL.",
    "de": "Die Seite wurde geöffnet, obwohl ihrem TLS-Zertifikat nicht vertraut wird. "
          "Sie stammt möglicherweise nicht vom Host in der URL.",
}
LOCALES = ["en", "de"]
# One row of the report: from the title of a screenshot to the end of its table row
ROW = re.compile(r'<strong class="screenshot-title">(?P<title>[^<]*)</strong>(?P<rest>.*?)</tr>', re.S)


def _render(evidence_db: sqlite3.Connection, locale: str, **config) -> str:
    settings = {"_locale": locale, "_translations": get_translations(locale)}
    settings.update(config)
    return ScreenshotsModule().render(evidence_db, 1, settings)


def _rows(html: str) -> dict[str, str]:
    return {match["title"]: match["rest"] for match in ROW.finditer(html)}


@pytest.fixture
def screenshots(evidence_db):
    """Three screenshots in a sequence and three without one: not verified, verified, no value."""
    for sequence in ("flow", None):
        for title, state in (("not verified", False), ("verified", True), ("no value", None)):
            insert_screenshot(
                evidence_db, 1, f"screenshots/{title}.png", f"{title}.png",
                captured_url=f"https://{title.replace(' ', '-')}.example/",
                title=f"{title} {'in a sequence' if sequence else 'alone'}",
                caption="caption", sequence_name=sequence, tls_verified=state,
            )
    evidence_db.commit()
    return evidence_db


@pytest.mark.parametrize("locale", LOCALES)
def test_only_the_screenshot_with_tls_verified_0_has_the_mark(screenshots, locale):
    html = _render(screenshots, locale)

    rows = _rows(html)
    assert len(rows) == 6
    for title, rest in rows.items():
        if title.startswith("not verified"):
            assert f'<span class="certificate-label">{MARK[locale]}:</span>' in rest
            assert NOTE[locale] in rest
        else:
            assert MARK[locale] not in rest
            assert "screenshot-certificate" not in rest
    # Once in the sequence and once among the screenshots without one
    assert html.count(MARK[locale]) == 2


@pytest.mark.parametrize("locale", LOCALES)
def test_the_mark_does_not_depend_on_the_url_being_printed(screenshots, locale):
    html = _render(screenshots, locale, include_url=False)

    assert html.count(MARK[locale]) == 2


@pytest.mark.parametrize("locale", LOCALES)
def test_a_report_without_such_a_screenshot_has_no_mark(evidence_db, locale):
    insert_screenshot(evidence_db, 1, "screenshots/a.png", "a.png", title="t", caption="c", tls_verified=True)
    insert_screenshot(evidence_db, 1, "screenshots/b.png", "b.png", title="u", caption="c", source="upload")
    evidence_db.commit()

    html = _render(evidence_db, locale)

    assert len(_rows(html)) == 2
    assert MARK[locale] not in html
    assert '<div class="screenshot-certificate">' not in html


@pytest.mark.parametrize("locale", LOCALES)
def test_the_template_inside_the_module_prints_the_mark_too(screenshots, locale, monkeypatch):
    """The module has a second template for the case that its file is not found."""
    monkeypatch.setattr(ScreenshotsModule, "get_template_path", lambda self: None)

    html = _render(screenshots, locale)

    assert html.count(f"<strong>{MARK[locale]}</strong>") == 2
    assert html.count(NOTE[locale]) == 2


def test_both_locales_have_the_two_texts():
    for locale in LOCALES:
        t = get_translations(locale)
        assert t["screenshot_certificate_not_verified"] == MARK[locale]
        assert t["screenshot_certificate_not_verified_note"] == NOTE[locale]
