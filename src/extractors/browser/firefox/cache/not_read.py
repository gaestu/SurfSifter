"""
Firefox Cache - one line in the logs for many cache files (#233)

A cache has thousands of files, and a damaged one can have thousands that
cannot be read. The reason of each is in its Browser Inventory row
(``UnreadParts``); the logs get one line with the number and the first files.
"""

from __future__ import annotations

from typing import List

from extractors._shared.log_text import EVIDENCE_TEXT_LIMIT

# Files that a line names
NAMED = 5


class CacheFiles:
    """The cache files of a run that a line of the log is about."""

    def __init__(self) -> None:
        self.count = 0
        self._first: List[str] = []

    def __bool__(self) -> bool:
        return self.count > 0

    def add(self, source_path: str, reason: str = "") -> None:
        self.count += 1
        if self.count <= NAMED:
            name = source_path[:EVIDENCE_TEXT_LIMIT]
            self._first.append(f"{name} ({reason[:EVIDENCE_TEXT_LIMIT]})" if reason else name)

    def line(self, what: str) -> str:
        """``what`` says what is wrong with the files."""
        more = self.count - len(self._first)
        return (
            f"Firefox Cache: {self.count} cache file(s) {what}: {'; '.join(self._first)}"
            + (f"; and {more} more" if more else "")
        )
