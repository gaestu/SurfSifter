"""
How an ingestion ended (issue #189): one set of words for the ingestion
frame, the process log and the statistics.
"""
from __future__ import annotations

from enum import Enum
from typing import Any, Optional

__all__ = ["IngestionStatus"]

# What the statistics stored for ``error`` up to v0.5.1-beta. Rows of
# existing cases keep it.
_EARLIER_WORDS = {"failed": "error"}


class IngestionStatus(str, Enum):
    """
    The outcome of an ingestion, stored as its value.

    - ``success``: complete
    - ``partial``: kept, but something could not be read
    - ``error``: failed; the database was not changed
    - ``cancelled``: cancelled; the database was not changed

    A member is the text it stands for: it compares equal to it, and is
    stored, formatted and written to JSON as it.
    """

    SUCCESS = "success"
    PARTIAL = "partial"
    ERROR = "error"
    CANCELLED = "cancelled"

    def __str__(self) -> str:
        return self.value

    def __format__(self, spec: str) -> str:
        # Python 3.10 and 3.12 format a member of a mixed-in type differently
        return format(self.value, spec)

    @property
    def kept(self) -> bool:
        """Whether the rows of the ingestion were kept."""
        return self in (IngestionStatus.SUCCESS, IngestionStatus.PARTIAL)

    @classmethod
    def read(cls, value: Any) -> Optional["IngestionStatus"]:
        """
        The status a stored or reported ``value`` stands for, also for a
        value an earlier version stored (``failed``). None for anything that
        is not the outcome of an ingestion (``running``, ``skipped``, NULL).
        """
        try:
            return cls(_EARLIER_WORDS.get(value, value))
        except (ValueError, TypeError):
            return None
