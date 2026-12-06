"""
Text from an evidence in a log line.

Partition names, file paths and error texts come from the image. In the run
log, the evidence log and processing.log such text must not start a new line
or be taken for markup. manifest.json keeps the unchanged values.

The writers of the logs keep every record on one line themselves
(``core.logging.OneLineFormatter``, ``WorkerCallbacks.on_log``): they write
each character that is not printable as an escape and cut a very long line.
``log_safe`` is for a line from which the exact text must be readable: it
also escapes the backslash (so an escape cannot be mistaken for text of the
evidence), ``<``, ``>`` and ``&``, and cuts at a short limit.
"""
from __future__ import annotations

from typing import List

__all__ = ["log_safe", "EVIDENCE_TEXT_LIMIT"]

# Longest path, reason or error text from an evidence in one log line of an
# extractor; manifest.json keeps the whole text
EVIDENCE_TEXT_LIMIT = 1000


def log_safe(text: object, limit: int = 200) -> str:
    """
    Make text from an evidence or from tool output safe for one log line.

    A partition name is written on the disk, and fls reports what it finds
    there. In a log line such text must not start a new line or be taken for
    markup by a viewer that renders rich text. Control characters, line and
    paragraph separators, ``<``, ``>``, ``&`` and the backslash are written
    as escapes (``\\n``, ``\\x3c``, ...), so the original text can still be
    read from the line; text over ``limit`` characters is cut and ends with
    ``...``. manifest.json keeps the unchanged values.
    """
    raw = str(text)
    out: List[str] = []
    for char in raw[:limit]:
        if char == "\\":
            out.append("\\\\")
        elif char in "<>&":
            out.append(f"\\x{ord(char):02x}")
        elif char.isprintable():
            out.append(char)
        else:
            out.append(char.encode("unicode_escape").decode("ascii"))
    if len(raw) > limit:
        out.append("...")
    return "".join(out)
