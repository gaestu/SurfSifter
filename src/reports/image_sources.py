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
taller than a page is left out of the PDF. A card therefore shows at most
``CARD_SOURCE_LINES`` lines and ``CARD_SOURCE_CHARS`` characters of them, and
the number of the others; the modules then list every source of such a
picture after the grid.
"""

from __future__ import annotations

import sqlite3
from typing import Dict, List, Optional, Sequence, Tuple

from core.database.helpers.image_names import (
    SOURCE_CACHE_URL,
    SOURCE_CARVER,
    SOURCE_FILE_SYSTEM,
    ImageSource,
    fetch_image_sources,
)

from .partitions import count_partitions, partition_heading

__all__ = [
    "CARD_SOURCE_CHARS",
    "CARD_SOURCE_LINES",
    "EXTRACTOR_DISPLAY_NAMES",
    "card_source_lines",
    "humanize_extractor",
    "image_source_lines",
]

# Source lines and characters a card of the image grid shows; a picture with
# more has its full list after the grid. On A4 at 11pt a card with about
# 1,200 characters of sources and nothing else still fits a page; the limit
# leaves room for the hashes, the dates, the URLs and the cache keys.
CARD_SOURCE_LINES = 10
CARD_SOURCE_CHARS = 600

# Human-readable display names for extractor identifiers
EXTRACTOR_DISPLAY_NAMES: Dict[str, str] = {
    "bulk_extractor": "Bulk Extractor",
    "bulk_extractor:images": "Bulk Extractor",
    "bulk_extractor_images": "Bulk Extractor",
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


def card_source_lines(lines: List[str]) -> Tuple[List[str], int]:
    """The source lines a grid card shows, and the number left out of it.

    The card shows the first lines in their fixed order, as long as they are
    at most ``CARD_SOURCE_LINES`` lines and ``CARD_SOURCE_CHARS`` characters.
    The modules print every line of a picture with lines left out after the
    grid.
    """
    shown: List[str] = []
    chars = 0
    for line in lines:
        chars += len(line)
        if len(shown) == CARD_SOURCE_LINES or chars > CARD_SOURCE_CHARS:
            break
        shown.append(line)
    return shown, len(lines) - len(shown)
