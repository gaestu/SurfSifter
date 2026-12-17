"""Sources of a picture with their facts, for the image report modules (issue #158).

A picture has one row in ``images`` and one row in ``image_discoveries`` per
find. The Images module and the Image List appendix name every source of a
picture on a line of its own, with the fact that locates it:

- the file system: the path on the evidence, and the partition when the
  pictures listed come from more than one partition (the rule of #93)
- a browser cache: the URL of the cache entry
- a carver: the offset on the evidence, or the output name of the carver
  when no offset was recorded
- another source (favicons, top sites, Media History, IndexedDB): the stored
  URL and the path of the database or folder it was read from

The lines are in the order of ``core.database.helpers.image_names.
fetch_image_sources``, which does not depend on the order of the ingestions.

WeasyPrint does not split a card of the image grid over two pages: a card
taller than a page is left out of the PDF (``reports.card_budget``). A card
therefore shows only the first source lines that fit its budget
(``CardBudget``), and the number of the others; the modules then list every
source of such a picture after the grid. The sources, the path of the copy,
the URLs and the cache keys of a card share one budget (``card_values``).
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, replace
from typing import Any, Dict, List, Optional, Sequence, Tuple

from core.database.helpers.image_names import (
    SOURCE_CACHE_URL,
    SOURCE_CARVER,
    SOURCE_FILE_SYSTEM,
    ImageSource,
    fetch_image_sources,
)

from .card_budget import CHAR_WIDTH, cut_to_width, printed_width, take_in_order
from .partitions import count_partitions, partition_heading

__all__ = [
    "CACHE_KEY_PREFIX",
    "EXTRACTOR_DISPLAY_NAMES",
    "IMAGES_CARD",
    "IMAGE_LIST_CARD",
    "CardBudget",
    "card_source_lines",
    "card_values",
    "humanize_extractor",
    "image_source_lines",
]


@dataclass(frozen=True)
class CardBudget:
    """What a card of an image grid shows of its texts of variable length.

    A character is counted by its width (``reports.card_budget``): 600
    characters are 600 digits or about 680 characters of an ordinary path or
    URL.

    - ``source_lines``, ``source_chars``: the sources, which come first; a
      picture with more has its full list after the grid
    - ``entries``, ``chars``: the sources, the path of the copy, the URLs and
      the cache keys together; in ``chars`` every entry counts its width and
      ``entry_chars`` more
    - ``entry_chars``: at least the characters of one line of the card. An
      entry begins a line and its last line can be nearly empty, so an entry
      takes at most its width and one line: with ``entry_chars`` counted for
      it, ``chars`` holds what the card can print whatever the lengths of the
      entries are
    - ``exif_line_chars``: characters an EXIF line of the card takes off
      ``source_chars`` and ``chars``
    """

    source_lines: int
    source_chars: int
    entries: int
    chars: int
    entry_chars: int
    exif_line_chars: int = 0

    def with_exif_lines(self, count: int) -> "CardBudget":
        """The budget of a card with ``count`` EXIF lines."""
        less = self.exif_line_chars * count
        return replace(self, source_chars=self.source_chars - less, chars=self.chars - less)


# Measured on A4 in both languages, in Liberation Sans and in DejaVu Sans,
# with every option on, a long name, no to five EXIF lines, a note under each
# list, and texts of the widest letter whose lengths, alike or mixed, leave the
# last line of each entry nearly empty: a card with this much is lower than a
# page (tests/reports/test_report_card_grid_pages.py). ``entry_chars`` is the
# most a line of the card holds. The budget leaves room after the sources for
# the start of a path. The text of an Images card is larger, and its budget
# smaller by 40 characters for each EXIF line.
IMAGES_CARD = CardBudget(
    source_lines=10, source_chars=450, entries=12, chars=880, entry_chars=36, exif_line_chars=40
)
IMAGE_LIST_CARD = CardBudget(source_lines=10, source_chars=600, entries=16, chars=1200, entry_chars=42)

# What the templates print before a cache key
CACHE_KEY_PREFIX = "\U0001f511 "

# Human-readable display names for extractor identifiers
EXTRACTOR_DISPLAY_NAMES: Dict[str, str] = {
    "bulk_extractor": "Bulk Extractor",
    "bulk_extractor:images": "Bulk Extractor",
    "bulk_extractor_images": "Bulk Extractor",
    # Read side for a case of an earlier version: Foremost Carver and Scalpel
    # were removed (issue #242); their rows keep their names in a report
    "foremost_carver": "Foremost Carver",
    "scalpel": "Scalpel",
    "swiftbeaver": "SwiftBeaver",
    "image_carving": "Image Carving",
    "filesystem_images": "Filesystem",
    "cache_simple": "Chromium Cache",
    "cache_blockfile": "Chromium Cache (Blockfile)",
    "cache_appcache": "Chromium Cache (AppCache)",
    "cache_firefox": "Firefox Cache",
    "browser_storage_indexeddb": "Browser Storage (IndexedDB)",
    "safari": "Safari",
    "safari_cache": "Safari Cache",
    "safari_favicons": "Safari Favicons",
    "firefox_favicons": "Firefox Favicons",
    "chromium_favicons": "Chromium Favicons",
    "media_history": "Chromium Media History",
}


def humanize_extractor(name: str) -> str:
    """Return a human-readable display name for an extractor identifier."""
    if name in EXTRACTOR_DISPLAY_NAMES:
        return EXTRACTOR_DISPLAY_NAMES[name]
    # Fallback: title-case with underscores replaced
    return name.replace("_", " ").title()


def _with_partition(path: str, partition: Optional[int], show: bool, t: Dict[str, str]) -> str:
    if not show:
        return path
    return f"{path} ({partition_heading(partition, t)})"


def _fact(source: ImageSource, show_partition: bool, t: Dict[str, str]) -> str:
    """The fact of one source, without the name of the extractor."""
    if source.kind == SOURCE_FILE_SYSTEM:
        return _with_partition(source.path or "", source.partition, show_partition, t)
    if source.kind == SOURCE_CACHE_URL:
        return source.url or ""
    if source.kind == SOURCE_CARVER:
        if source.offset is not None:
            return (
                t.get("source_offset", "offset {offset} (0x{hex})")
                .replace("{offset}", str(source.offset))
                .replace("{hex}", f"{source.offset:X}")
            )
        return source.output or ""
    facts = []
    if source.url:
        facts.append(source.url)
    if source.path:
        facts.append(_with_partition(source.path, source.partition, show_partition, t))
    return ", ".join(facts)


def image_source_lines(
    db_conn: sqlite3.Connection,
    evidence_id: int,
    image_ids: Sequence[int],
    t: Dict[str, str],
) -> Dict[int, List[str]]:
    """One line per source of each picture: ``"<extractor>: <fact>"``.

    Equal lines are given once. Pictures without a find are left out. A
    database error gives no lines, as the other optional image lookups of
    the modules do.
    """
    try:
        sources = fetch_image_sources(db_conn, evidence_id, image_ids)
    except sqlite3.Error:
        return {}
    show_partition = count_partitions(
        source.partition
        for image_sources in sources.values()
        for source in image_sources
        if source.kind == SOURCE_FILE_SYSTEM
    ) > 1
    result: Dict[int, List[str]] = {}
    for image_id, image_sources in sources.items():
        lines: List[str] = []
        for source in image_sources:
            fact = _fact(source, show_partition, t)
            label = humanize_extractor(source.discovered_by)
            line = f"{label}: {fact}" if fact else label
            if line not in lines:
                lines.append(line)
        result[image_id] = lines
    return result


def card_source_lines(lines: Sequence[str], budget: CardBudget) -> Tuple[List[str], int]:
    """The source lines a grid card shows, and the number left out of it.

    The card shows the first lines in their fixed order, as long as they are
    at most ``budget.source_lines`` lines and ``budget.source_chars``
    characters wide as printed (``reports.card_budget``). The modules print
    every line of a picture with lines left out after the grid.
    """
    count = 0
    used = 0

    def fits(width: int) -> bool:
        nonlocal count, used
        if count == budget.source_lines or used + width > budget.source_chars * CHAR_WIDTH:
            return False
        count += 1
        used += width
        return True

    return take_in_order(lines, fits)


def card_values(
    budget: CardBudget,
    sources: Sequence[str] = (),
    path: str = "",
    urls: Sequence[str] = (),
    cache_keys: Sequence[str] = (),
    exif_lines: int = 0,
) -> Dict[str, Any]:
    """What a card of the image grid shows of its texts of variable length.

    Pass only what the card prints (an option that is off gives an empty
    value), and the number of its EXIF lines. The texts are taken in the
    order of the card: the sources (as ``card_source_lines`` gives them), the
    path of the copy, the URLs, the cache keys, as long as all of them
    together are at most ``budget.entries`` entries and ``budget.chars``
    characters wide. A path that does not fit is cut to the width left
    (``path_cut``); a URL or a cache key that does not fit ends its list on
    the card. Returns, for the template:

    - ``card_sources``, ``more_sources``: the source lines shown and the
      number left out
    - ``card_path``, ``path_cut``: the start of the path, and whether it is cut
    - ``card_urls``, ``more_urls`` and ``card_cache_keys``,
      ``more_cache_keys``: as for the sources
    - ``listed_after``: whether the module lists something of the picture
      after the grid
    """
    budget = budget.with_exif_lines(exif_lines)
    total = budget.chars * CHAR_WIDTH
    entry = budget.entry_chars * CHAR_WIDTH
    card_sources, more_sources = card_source_lines(sources, budget)
    entries = len(card_sources)
    used = sum(printed_width(line) + entry for line in card_sources)

    def fits(width: int) -> bool:
        nonlocal entries, used
        if entries >= budget.entries or used + width + entry > total:
            return False
        entries += 1
        used += width + entry
        return True

    card_path, path_cut = path, False
    if path and not fits(printed_width(path)):
        # The sources take at most budget.source_chars and budget.source_lines,
        # so there is room for the start of a path
        card_path, path_cut = cut_to_width(path, total - used - entry), True
        entries += 1
        used = total
    card_urls, more_urls = take_in_order(urls, fits)
    # The card prints a key after the sign of a key
    card_cache_keys, more_cache_keys = take_in_order(cache_keys, fits, CACHE_KEY_PREFIX)
    return {
        "card_sources": card_sources,
        "more_sources": more_sources,
        "card_path": card_path,
        "path_cut": path_cut,
        "card_urls": card_urls,
        "more_urls": more_urls,
        "card_cache_keys": card_cache_keys,
        "more_cache_keys": more_cache_keys,
        "listed_after": bool(more_sources or path_cut or more_urls or more_cache_keys),
    }
