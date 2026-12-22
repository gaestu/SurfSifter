"""
Notes for the searches of a partition that failed (#232).

Chromium Cache and Chromium Extensions search a partition for the path
patterns of every browser. What lies below a folder that could not be read is
missing from the result, so a failed search is a warning in the run log, a
note in the manifest and status ``partial``. A folder high up (``Users``)
fails almost all patterns of a browser with one error: ``report_failed_patterns``
makes one note per browser (or embedded root) and kind of search, not one per
pattern. The CacheStorage search keeps its own notes, one per pattern or
origin folder (#162).

The searches add their notes to a list (``discovery_notes``); the extractor
adds the partition and hands them to ``record_discovery_notes``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Iterable, List, Mapping, Optional

from core.logging import get_logger
from extractors._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe

if TYPE_CHECKING:
    from ...callbacks import ExtractorCallbacks

LOGGER = get_logger("extractors.browser.chromium.search_failures")


def report_search_failure(
    note: str,
    error: Exception,
    notes: Optional[List[str]],
    callbacks: "ExtractorCallbacks",
) -> None:
    """
    Report one search that failed.

    The application log gets the note as a warning with the traceback of
    ``error``. The note goes to ``notes`` if given, for
    ``record_discovery_notes``; otherwise it goes to the run log as a warning.
    """
    LOGGER.warning("%s", log_safe(note, EVIDENCE_TEXT_LIMIT), exc_info=error)
    if notes is not None:
        notes.append(note)
    else:
        callbacks.on_log(log_safe(note, EVIDENCE_TEXT_LIMIT), "warning")


def report_failed_patterns(
    label: str,
    what: str,
    patterns: Iterable[str],
    errors: Mapping[str, Exception],
    notes: Optional[List[str]],
    callbacks: "ExtractorCallbacks",
) -> None:
    """
    Report the patterns of one browser (or embedded root) that could not be
    searched, as one note; nothing if none of them failed.

    The note has the number of patterns that failed, the first error, the
    pattern it belongs to and the number of other errors. Each failed pattern
    is a debug line in the application log.

    Args:
        label: Who the patterns belong to (the name of the browser)
        what: What the patterns find ("disk cache folder", "extension manifest")
        patterns: All patterns of the search, in their order
        errors: Pattern -> error (``PathSearch.errors``); it can hold patterns
            of other searches
        notes: See ``report_search_failure``
        callbacks: See ``report_search_failure``
    """
    searched = list(dict.fromkeys(patterns))
    failed = [pattern for pattern in searched if pattern in errors]
    if not failed:
        return
    for pattern in failed:
        LOGGER.debug("Pattern %s failed: %s", log_safe(pattern), log_safe(errors[pattern]))

    first = errors[failed[0]]
    note = (
        f"{label}: {len(failed):d} of {len(searched):d} {what} patterns could not be "
        f"searched completely: {first} (first pattern: '{failed[0]}')"
    )
    other_errors = {str(errors[pattern]) for pattern in failed} - {str(first)}
    if other_errors:
        note += f" (other errors: {len(other_errors):d})"
    report_search_failure(note, first, notes, callbacks)
