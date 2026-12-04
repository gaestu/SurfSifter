"""
Marks the File List stores in ``file_list.metadata`` (#121).

The File List writes them for rows generated with SleuthKit ``fls``; the
shared discovery of the browser extractors reads them. Both use this module,
so the format is defined once.

``REALLOC_METADATA``
    The row's name is deleted and fls marked it ``(deleted-realloc)``: its
    metadata record is allocated again, possibly to another file. Other fls
    rows have no metadata.
"""

from __future__ import annotations

import json
from typing import Any

__all__ = ["REALLOC_METADATA", "is_realloc"]

REALLOC_METADATA = json.dumps({"realloc": True})


def is_realloc(metadata: Any) -> bool:
    """
    Whether ``file_list.metadata`` holds the realloc mark.

    Any other value (NULL, text of an old import, invalid JSON, a JSON value
    that is not an object with ``"realloc": true``) is no mark.
    """
    if not metadata or not isinstance(metadata, str):
        return False
    try:
        parsed = json.loads(metadata)
    except ValueError:
        return False
    return isinstance(parsed, dict) and parsed.get("realloc") is True
