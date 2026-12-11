"""The budget of a card of the image and download grids (issue #212).

A card taller than a page is left out of a report PDF made with WeasyPrint.
A card of the Images module and of the Image List appendix therefore shows
its sources, the path of the copy, its URLs and its cache keys only up to one
budget; a card of the Download List appendix shows its URL up to a budget of
its own. A character is counted by its printed width. What is left off a
card is listed in full after the grid. That a card at its budget is lower
than a page is measured in ``test_report_card_grid_pages.py``.
"""

from __future__ import annotations

import re
import sqlite3
from dataclasses import replace
from typing import List

import pytest

from core.database.helpers.images import insert_image_with_discovery
from core.database.schema.validator import _baseline_connection
from reports.appendix.download_list.module import CARD_DOMAIN_CHARS, CARD_URL_CHARS, AppendixDownloadListModule
from reports.appendix.image_list.module import AppendixImageListModule
from reports.card_budget import CHAR_WIDTH, card_text, cut_to_width, printed_width, take_in_order
from reports.image_sources import CACHE_KEY_PREFIX, IMAGE_LIST_CARD, IMAGES_CARD, CardBudget, card_source_lines, card_values
from reports.locales import get_translations
from reports.modules.images.module import ImagesModule

EV = 1
RLO = "\u202e"  # a direction override, printed as a mark

# A budget with round numbers for the tests of card_values
BUDGET = CardBudget(source_lines=3, source_chars=100, entries=8, chars=200, entry_chars=0, exif_line_chars=10)


def texts(html: str, css_class: str) -> List[str]:
    """Text of every ``<div class="css_class">``, whitespace collapsed."""
    found = []
    for match in re.finditer(rf'<div class="{css_class}"[^>]*>(.*?)</div>', html, re.S):
        found.append(" ".join(re.sub(r"<[^>]+>", "", match.group(1)).split()))
    return found


def digits(count: int, digit: str = "0") -> str:
    """A text that is ``count`` characters wide."""
    return digit * count


# ── Counting and cutting ──────────────────────────────────────────────


def test_a_digit_is_one_character_wide():
    assert printed_width("0123456789") == 10 * CHAR_WIDTH


def test_a_wide_letter_counts_more_than_a_narrow_one():
    assert printed_width("W") > printed_width("a") > printed_width("i")


def test_a_character_outside_ascii_counts_more_than_any_ascii_letter():
    assert printed_width("写") == printed_width("😀") == printed_width("Ш") > printed_width("W")


def test_the_mark_of_a_character_that_draws_nothing_is_counted():
    # A direction override is printed as ⟦U+202E⟧
    assert printed_width(f"a{RLO}b") == printed_width("a") + printed_width("\u27e6U+202E\u27e7") + printed_width("b")


def test_cut_to_width_keeps_the_start_within_the_width():
    assert cut_to_width("012345", 4 * CHAR_WIDTH) == "0123"
    assert cut_to_width("012", 10 * CHAR_WIDTH) == "012"
    assert cut_to_width("写写写", printed_width("写写") + 1) == "写写"
    # A mark is not cut in two
    assert cut_to_width(f"01{RLO}23", printed_width(f"01{RLO}") - 1) == "01"


def test_card_text():
    assert card_text("0123", 4) == ("0123", False)
    assert card_text("01234", 4) == ("0123", True)


def test_take_in_order_ends_at_the_first_value_that_does_not_fit():
    room = [10 * CHAR_WIDTH]

    def fits(width):
        if width > room[0]:
            return False
        room[0] -= width
        return True

    assert take_in_order(["0000", "00000000", "0"], fits) == (["0000"], 2)


# ── The budget of an image card ────────────────────────────────────────


@pytest.mark.parametrize("budget", [IMAGES_CARD, IMAGE_LIST_CARD], ids=["images", "image_list"])
def test_the_budget_leaves_room_after_the_sources(budget):
    with_exif = budget.with_exif_lines(5)
    assert budget.entries > budget.source_lines + 1
    assert with_exif.chars > with_exif.source_chars > 0


def test_an_exif_line_takes_room_off_the_card():
    assert BUDGET.with_exif_lines(2) == CardBudget(3, 80, 8, 180, 0, 10)
    assert IMAGE_LIST_CARD.with_exif_lines(5) == IMAGE_LIST_CARD


def test_a_card_without_values_lists_nothing_after_the_grid():
    assert card_values(BUDGET) == {
        "card_sources": [], "more_sources": 0, "card_path": "", "path_cut": False,
        "card_urls": [], "more_urls": 0, "card_cache_keys": [], "more_cache_keys": 0,
        "listed_after": False,
    }


@pytest.mark.parametrize("sources", [
    [digits(10)] * 2,
    [digits(10)] * 5,
    [digits(60), digits(60)],
    [digits(101)],
])
def test_the_sources_are_shown_as_card_source_lines_gives_them(sources):
    values = card_values(BUDGET, sources, digits(2000), [digits(2000)], [digits(2000)])

    assert (values["card_sources"], values["more_sources"]) == card_source_lines(sources, BUDGET)


def test_card_source_lines_keeps_to_the_lines_and_the_width():
    assert card_source_lines([digits(10)] * 5, BUDGET) == ([digits(10)] * 3, 2)
    assert card_source_lines([digits(50), digits(50), digits(1)], BUDGET) == ([digits(50)] * 2, 1)
    assert card_source_lines(["W" * 60, "W" * 60], BUDGET) == (["W" * 60], 1)


def test_short_values_stay_on_the_card():
    values = card_values(BUDGET, ["Filesystem: a.jpg"], "carved/a.jpg", ["https://a/1", "https://a/2"], ["key"])

    assert values["card_sources"] == ["Filesystem: a.jpg"]
    assert (values["card_path"], values["path_cut"]) == ("carved/a.jpg", False)
    assert (values["card_urls"], values["more_urls"]) == (["https://a/1", "https://a/2"], 0)
    assert (values["card_cache_keys"], values["more_cache_keys"]) == (["key"], 0)
    assert values["listed_after"] is False


def test_the_urls_end_where_the_width_is_used_up_and_the_cache_keys_go_on():
    urls = [digits(90, "1"), digits(90, "2"), digits(21, "3"), digits(1, "4")]

    values = card_values(BUDGET, [], "", urls, [digits(10, "5")])

    # The third URL does not fit and ends the list; the fourth would fit but
    # is not shown without the third
    assert (values["card_urls"], values["more_urls"]) == (urls[:2], 2)
    assert (values["card_cache_keys"], values["more_cache_keys"]) == ([digits(10, "5")], 0)
    assert values["listed_after"] is True


def test_wide_letters_take_more_of_the_budget_than_digits():
    assert card_values(BUDGET, urls=[digits(150)])["more_urls"] == 0
    assert card_values(BUDGET, urls=["W" * 150])["more_urls"] == 1


def test_the_entries_of_a_card_are_limited():
    values = card_values(BUDGET, ["s"] * 2, "p", ["u"] * 100, ["k"] * 100)

    assert values["card_urls"] == ["u"] * (BUDGET.entries - 2 - 1)
    assert values["more_urls"] == 100 - (BUDGET.entries - 3)
    assert (values["card_cache_keys"], values["more_cache_keys"]) == ([], 100)


def test_a_path_that_does_not_fit_is_cut_to_the_width_left():
    path = "carved/" + "写" * 500

    values = card_values(BUDGET, [digits(50)], path, ["u"], ["k"])

    assert values["path_cut"] is True
    assert path.startswith(values["card_path"])
    left = (BUDGET.chars - 50) * CHAR_WIDTH
    assert left - printed_width("写") < printed_width(values["card_path"]) <= left
    # Nothing fits after a cut path
    assert (values["card_urls"], values["more_urls"]) == ([], 1)
    assert (values["card_cache_keys"], values["more_cache_keys"]) == ([], 1)
    assert values["listed_after"] is True


def test_a_path_with_the_sources_at_their_limit_still_shows_its_start():
    values = card_values(BUDGET, [digits(50), digits(50)], digits(5000))

    assert values["card_path"] == digits(BUDGET.chars - BUDGET.source_chars)


def test_every_entry_costs_a_line_more_than_its_width():
    # An entry can end with a nearly empty line: 10 characters and 20 for the line
    budget = replace(BUDGET, entry_chars=20)
    values = card_values(budget, ["0" * 10], "0" * 10, ["0" * 10] * 20)

    assert len(values["card_urls"]) == 200 // 30 - 2
    assert values["more_urls"] == 20 - len(values["card_urls"])


def test_a_path_cut_on_a_card_leaves_room_for_its_own_line():
    budget = replace(BUDGET, entry_chars=20)

    values = card_values(budget, [digits(50)], digits(5000))

    # 200 - (50 + 20) for the source - 20 for the line of the path
    assert values["card_path"] == digits(110)


def test_a_cache_key_is_counted_with_the_sign_before_it():
    assert CACHE_KEY_PREFIX.startswith("\U0001f511")
    assert card_values(BUDGET, urls=[digits(200)])["more_urls"] == 0
    assert card_values(BUDGET, cache_keys=[digits(200)])["more_cache_keys"] == 1


def test_exif_lines_make_the_budget_smaller():
    urls = [digits(40)] * 4

    assert card_values(BUDGET, urls=urls)["more_urls"] == 0
    # Five EXIF lines take 50 characters off the 200
    assert card_values(BUDGET, urls=urls, exif_lines=5)["more_urls"] == 1


# ── What the modules print ─────────────────────────────────────────────


def _picture_with_urls(count: int, length: int) -> sqlite3.Connection:
    """One picture found by the Chromium Cache under ``count`` URLs."""
    conn = _baseline_connection()
    for number in range(count):
        url = f"https://cdn.example.com/{number:03d}/" + "u" * length
        insert_image_with_discovery(
            conn, EV,
            {"rel_path": "cache_simple/carved/" + "p" * 40 + ".jpg", "filename": "ab.jpg",
             "sha256": "c" * 64, "md5": "e" * 32, "size_bytes": 10},
            {"discovered_by": "cache_simple", "run_id": "r", "cache_url": url, "cache_key": "1/0/_dk_" + url},
        )
    conn.commit()
    return conn


def _render(module, conn, locale="en", **config) -> str:
    return module.render(conn, EV, {"_translations": get_translations(locale), "_locale": locale, **config})


@pytest.mark.parametrize(
    "module, prefix", [(ImagesModule(), "image"), (AppendixImageListModule(), "appendix-image")],
    ids=["images", "appendix"],
)
def test_urls_and_cache_keys_left_off_a_card_are_listed_after_the_grid(module, prefix):
    conn = _picture_with_urls(30, 120)
    every_url = [f"https://cdn.example.com/{number:03d}/" + "u" * 120 for number in range(30)]

    # Without the sources (the Image List prints them always)
    html = _render(module, conn, include_url=True, include_cache_key=True, include_filepath=True, include_sources=False)

    shown = texts(html, f"{prefix}-url")
    assert 0 < len(shown) < 30
    assert shown == every_url[: len(shown)]
    keys_shown = len(texts(html, f"{prefix}-cache-key"))
    assert texts(html, f"{prefix}-values-more") == [
        f"and {30 - len(shown)} more URLs, listed after the images",
        f"and {30 - keys_shown} more cache keys, listed after the images" if keys_shown
        else "30 cache keys, listed after the images",
    ]
    # After the grid: the picture, then every URL and every cache key
    assert texts(html, f"{prefix}-sources-after-title") == [
        "Sources, paths, URLs and cache keys not shown in full on the cards"
    ]
    assert len(texts(html, f"{prefix}-sources-entry-name")) == 1
    listed = every_url + ["1/0/_dk_" + url for url in every_url]
    if prefix == "image":
        assert texts(html, f"{prefix}-listed-label") == ["URLs:", "Cache keys:"]
        assert texts(html, f"{prefix}-source-listed") == listed
    else:
        # Thirty sources do not fit the card either
        assert texts(html, f"{prefix}-listed-label") == ["Found by:", "URLs:", "Cache keys:"]
        assert texts(html, f"{prefix}-source-listed")[-60:] == listed
    conn.close()


@pytest.mark.parametrize(
    "module, prefix", [(ImagesModule(), "image"), (AppendixImageListModule(), "appendix-image")],
    ids=["images", "appendix"],
)
def test_a_long_path_is_cut_on_the_card_and_listed_in_full(module, prefix):
    conn = _baseline_connection()
    rel_path = "filesystem_images/" + "/".join(["folder"] * 300) + "/a.jpg"
    insert_image_with_discovery(
        conn, EV,
        {"rel_path": rel_path, "filename": "a.jpg", "sha256": "c" * 64, "md5": "e" * 32, "size_bytes": 10},
        {"discovered_by": "filesystem_images", "run_id": "r", "fs_path": "Users/a.jpg"},
    )
    conn.commit()

    html = _render(module, conn, "de", include_filepath=True)

    path_text = texts(html, f"{prefix}-path")[0]
    assert path_text.startswith("Kopie: filesystem_images/folder/")
    assert path_text.endswith("… vollständig nach den Bildern aufgeführt")
    assert texts(html, f"{prefix}-sources-after-title") == [
        "Quellen, Pfade, URLs und Cache-Schlüssel, die auf den Karten nicht vollständig stehen"
    ]
    assert texts(html, f"{prefix}-listed-label") == ["Kopie:"]
    assert texts(html, f"{prefix}-source-listed") == [rel_path]
    conn.close()


@pytest.mark.parametrize(
    "module, prefix", [(ImagesModule(), "image"), (AppendixImageListModule(), "appendix-image")],
    ids=["images", "appendix"],
)
def test_a_card_whose_values_fit_lists_nothing_after_the_grid(module, prefix):
    conn = _picture_with_urls(2, 40)

    html = _render(module, conn, include_url=True, include_cache_key=True, include_filepath=True)

    assert len(texts(html, f"{prefix}-url")) == 2
    assert len(texts(html, f"{prefix}-cache-key")) == 2
    assert texts(html, f"{prefix}-values-more") == []
    assert texts(html, f"{prefix}-path") == ["Copy: cache_simple/carved/" + "p" * 40 + ".jpg"]
    assert f'class="{prefix}-sources-after"' not in html
    conn.close()


def test_the_images_module_without_the_options_takes_no_room_for_them():
    conn = _picture_with_urls(30, 120)

    html = _render(ImagesModule(), conn)

    assert texts(html, "image-url") == []
    assert texts(html, "image-values-more") == []
    # Only the sources are listed after the grid, under the title of #158
    assert texts(html, "image-sources-after-title") == ["Sources of images with long source lists"]
    assert texts(html, "image-listed-label") == []
    conn.close()


def _downloads(*urls: str) -> sqlite3.Connection:
    conn = _baseline_connection()
    for number, url in enumerate(urls, start=1):
        conn.execute(
            "INSERT INTO downloads (evidence_id, url, domain, file_type, status, filename, md5,"
            " queued_at_utc, completed_at_utc) VALUES (?, ?, 'example.com', 'image', 'completed', ?, ?,"
            " '2024-01-01T10:00:00', ?)",
            (EV, url, f"d{number}.jpg", f"{number:032x}", f"2024-01-0{number}T10:00:00"),
        )
    conn.commit()
    return conn


@pytest.mark.parametrize("locale, note, title", [
    ("en", "listed in full after the images", "URLs not shown in full on the cards"),
    ("de", "vollständig nach den Bildern aufgeführt", "URLs, die auf den Karten nicht vollständig stehen"),
])
def test_a_download_url_too_long_for_its_card_is_listed_in_full(locale, note, title):
    long_url = "https://cdn.example.com/" + digits(CARD_URL_CHARS)
    conn = _downloads("https://example.com/short.jpg", long_url)

    html = _render(AppendixDownloadListModule(), conn, locale, sort_by="date_asc")

    cards = texts(html, "appendix-download-url")
    assert cards[0] == "URL: https://example.com/short.jpg"
    assert cards[1] == f"URL: {card_text(long_url, CARD_URL_CHARS)[0]}… {note}"
    assert texts(html, "appendix-download-urls-after-title") == [title]
    assert texts(html, "appendix-download-urls-entry-name") == [f"d2.jpg (MD5: {2:032x})"]
    assert texts(html, "appendix-download-url-listed") == [f"URL: {long_url}"]
    conn.close()


def test_a_domain_too_long_for_its_card_is_listed_in_full():
    long_domain = "user:" + "W" * CARD_DOMAIN_CHARS + "@example.com:8080"
    conn = _downloads("https://example.com/a.jpg")
    conn.execute("UPDATE downloads SET domain = ?", (long_domain,))
    conn.commit()

    html = _render(AppendixDownloadListModule(), conn, "de")

    domain = texts(html, "appendix-download-domain")[0]
    assert domain.endswith("… vollständig nach den Bildern aufgeführt")
    assert long_domain not in domain
    assert texts(html, "appendix-download-urls-after-title") == [
        "URLs und Domains, die auf den Karten nicht vollständig stehen"
    ]
    assert texts(html, "appendix-download-url-listed") == [f"Domäne: {long_domain}"]
    conn.close()


def test_a_download_url_that_fits_lists_nothing_after_the_grid():
    url = "https://example.com/" + digits(CARD_URL_CHARS - 40)
    conn = _downloads(url)

    html = _render(AppendixDownloadListModule(), conn)

    assert texts(html, "appendix-download-url") == [f"URL: {url}"]
    assert 'class="appendix-download-urls-after"' not in html
    conn.close()


def test_without_urls_no_download_url_is_listed():
    conn = _downloads("https://cdn.example.com/" + digits(CARD_URL_CHARS * 2))

    html = _render(AppendixDownloadListModule(), conn, include_url=False)

    assert 'class="appendix-download-urls-after"' not in html
    assert digits(50) not in html
    conn.close()


@pytest.mark.parametrize("include_hash", [True, False])
def test_a_download_card_carries_its_md5_only_with_include_hash(include_hash):
    conn = _downloads("https://example.com/a.jpg")

    html = _render(AppendixDownloadListModule(), conn, include_hash=include_hash)

    md5 = f"{1:032x}" if include_hash else ""
    assert f'data-card-name="d1.jpg" data-card-md5="{md5}"' in html
    conn.close()
