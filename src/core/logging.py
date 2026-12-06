from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from logging import Logger
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional

LOG_FILE_NAME = "processing.log"

# Longest line of one log record, in characters of the text as it arrives.
# What is over it is left out and the number of characters left out is
# written at the end of the line.
LOG_LINE_LIMIT = 10_000

# Longest text of several lines in one record (a traceback, a message for a
# log box of the user interface), counted after each of its lines was cut at
# LOG_LINE_LIMIT. The lines over it are left out and counted in a last line.
LOG_BLOCK_LIMIT = 100_000

# Start of every line of a record after its first one. A record starts at the
# left margin, so an indented line is never the start of a record.
CONTINUATION_INDENT = "    "


def _escaped(text: str) -> str:
    """Write every character that is not printable as an escape (``\\n``, ``\\x1b``, ``\\u202e``)."""
    if text.isprintable():
        return text
    return "".join(
        ch if ch.isprintable() else ch.encode("unicode_escape").decode("ascii")
        for ch in text
    )


def _cut(text: str, limit: Optional[int]) -> tuple[str, str]:
    """The first ``limit`` characters of ``text`` and the note about the rest."""
    if limit is None or len(text) <= limit:
        return text, ""
    return text[:limit], f"... [{len(text) - limit} more characters]"


def one_line(text: object, limit: Optional[int] = LOG_LINE_LIMIT) -> str:
    """
    A text as one line of a log.

    A log line can hold text from an evidence: a file name, a path, a value
    of a file, the text of an error. Such text must not start a new line (a
    line that looks like a record of its own), and must not reach a terminal
    or a viewer as a control character. Every character that is not printable
    (line breaks, control characters, the separators and format characters
    of Unicode such as U+2028 or U+202E, a lone surrogate) is written as an
    escape, so the text can still be read from the line. Text over ``limit``
    characters is cut; the line then ends with the number of characters left
    out. With ``limit=None`` nothing is cut.

    The log writers of the application call this for every record, so a
    caller does not have to. Printable text up to the limit is returned
    unchanged. A backslash of the text is written as it is (``log_safe`` of
    the extractors escapes it too), so ``\\n`` in a line can also be these
    two characters of the text. A text is cut in one place only, where it
    is written or shown: a line that is cut a second time would end with a
    number that counts the first note and not what was left out before.
    Whoever hands a text on (a signal to the user interface) uses
    ``limit=None``.
    """
    line, note = _cut(str(text), limit)
    return _escaped(line) + note


def record_lines(
    text: object, limit: int = LOG_BLOCK_LIMIT, line_limit: int = LOG_LINE_LIMIT
) -> str:
    """
    A text of several lines as one log record.

    For a text whose lines are made by the application, with values in them
    that may come from an evidence: a traceback, a list of counts. The line
    breaks stay; every line after the first is indented, so none of them
    can be taken for a record of its own. Within a line the rule of
    ``one_line()`` holds, with ``line_limit``. When the lines together are
    over ``limit`` characters, the rest of them is left out and a last line
    says how many.
    """
    raw_lines = str(text).split("\n")
    lines = []
    used = 0
    for number, raw in enumerate(raw_lines):
        line = one_line(raw.removesuffix("\r"), line_limit)
        used += len(line) + 1
        if number and used > limit:
            lines.append(f"{CONTINUATION_INDENT}... [{len(raw_lines) - number} more lines]")
            break
        lines.append(CONTINUATION_INDENT + line if number and line else line)
    return "\n".join(lines)


class UtcFormatter(logging.Formatter):
    """Formatter that renders timestamps in UTC using ISO-8601."""

    converter = time.gmtime

    def formatTime(self, record: logging.LogRecord, datefmt: Optional[str] = None) -> str:
        # The second the record was made in, not the nearest one
        dt = datetime.fromtimestamp(int(record.created), tz=timezone.utc)
        if datefmt:
            return dt.strftime(datefmt)
        return dt.isoformat(timespec="seconds")


class OneLineFormatter(UtcFormatter):
    """
    The formatter of every log the application writes: one record, one line.

    The line of a record (time, level, name and message) goes through
    ``one_line()``. A traceback (``exc_info``, ``stack_info``) follows on
    lines of its own, each of them indented and escaped the same way. So a
    line that starts at the left margin is always the start of a record the
    application wrote, whatever text the record holds.
    """

    def format(self, record: logging.LogRecord) -> str:
        record.message = record.getMessage()
        if self.usesTime():
            record.asctime = self.formatTime(record, self.datefmt)
        text = one_line(self.formatMessage(record))
        if record.exc_info and not record.exc_text:
            # Kept on the record, as logging.Formatter does
            record.exc_text = self.formatException(record.exc_info)
        blocks = [record.exc_text]
        if record.stack_info:
            blocks.append(self.formatStack(record.stack_info))
        for block in blocks:
            if block:
                text += "\n" + CONTINUATION_INDENT + record_lines(block.rstrip("\n"))
        return text


def log_traceback_text(
    logger: Logger, level: int, message: str, *args: object, traceback_text: str
) -> None:
    """
    Write one record with a traceback that is only a text.

    For an error that reaches its handler as two texts (a worker thread
    hands the text of the error and of the traceback to the GUI thread).
    Where the exception itself is at hand, use ``exc_info=True``. The text
    is written like a traceback: after the line of the record, on indented
    lines.
    """
    if not logger.isEnabledFor(level):
        return
    record = logger.makeRecord(
        logger.name, level, "(traceback text)", 0, message, args, None,
        sinfo=str(traceback_text).rstrip("\n") or None,
    )
    logger.handle(record)


def configure_logging(
    log_dir: Path,
    level: int = logging.INFO,
    max_bytes: int = 50 * 1024 * 1024,  # 50 MB default
    backup_count: int = 10,
) -> Logger:
    """
    Configure the root logger with console and rotating file handlers.

    Args:
        log_dir: Directory for log files
        level: Logging level (default: INFO)
        max_bytes: Maximum size per log file before rotation (default: 50 MB)
        backup_count: Number of backup files to keep (default: 10)

    Returns:
        Configured root logger
    """
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / LOG_FILE_NAME

    formatter = OneLineFormatter(
        fmt="%(asctime)sZ %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    root_logger = logging.getLogger("surfsifter")
    root_logger.setLevel(level)
    root_logger.handlers.clear()

    # Use RotatingFileHandler for size-based log rotation
    file_handler = RotatingFileHandler(
        log_path,
        maxBytes=max_bytes,
        backupCount=backup_count,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    root_logger.addHandler(file_handler)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)

    # A logger outside the "surfsifter" namespace has no handler and is
    # written to the console by the handler of last resort
    if logging.lastResort is not None:
        logging.lastResort.setFormatter(OneLineFormatter("%(message)s"))

    root_logger.debug("Logging configured. File: %s (max %d MB, %d backups)",
                      log_path, max_bytes // (1024 * 1024), backup_count)
    return root_logger


def get_logger(name: Optional[str] = None) -> Logger:
    """Return a child logger under the application namespace."""
    base = logging.getLogger("surfsifter")
    if name:
        return base.getChild(name)
    return base
