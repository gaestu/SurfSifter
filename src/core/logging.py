from __future__ import annotations

import contextlib
import logging
import os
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


def _keep_under_next_number(path: str) -> str:
    """
    Rename a log file to its own name with the next number as ending.

    ``case_audit.log`` becomes ``case_audit.log.3`` when ``.2`` is the
    highest number in its folder. No file is deleted or replaced: the new
    name is taken first, by creating it (which fails when it exists), and
    only the empty file made that way is replaced. When the rename fails,
    that file is removed again, and only if it is empty: on a network file
    system an error can be reported for a rename that was done, and the
    name then holds the log.
    """
    folder, name = os.path.split(path)
    prefix = name + "."
    numbers = [
        int(entry[len(prefix):])
        for entry in os.listdir(folder or ".")
        if entry.startswith(prefix)
        and entry[len(prefix):].isascii() and entry[len(prefix):].isdecimal()
    ]
    number = max(numbers, default=0) + 1
    while True:
        target = f"{path}.{number}"
        try:
            os.close(os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
        except FileExistsError:
            number += 1
            continue
        try:
            os.replace(path, target)
        except OSError:
            # Only the empty file made above, never a file with records
            with contextlib.suppress(OSError):
                if os.stat(target).st_size == 0:
                    os.unlink(target)
            raise
        return target


class KeepAllRotatingFileHandler(RotatingFileHandler):
    """
    The handler of every log file the application writes: a new file at a
    size, and every file is kept.

    ``RotatingFileHandler`` with a ``backupCount`` deletes the oldest file at
    a rotation, and without one it never starts a new file. Here the full
    file gets the next number that is free (``processing.log.1``, then
    ``.2``, ...) and keeps that name; a higher number is a later file. A
    file is never deleted, replaced or renamed a second time.

    When the full file cannot be renamed (it is open in another program on
    Windows, the folder cannot be written to), the log continues in the same
    file, so no record is lost. The application log gets one warning, and
    the rotation is tried again when the file has grown by another tenth of
    the size.

    A handler that was closed does not open its file again. ``FileHandler``
    opens a closed file again for the next record; a record that another
    thread hands to the handler while it is closed is left out instead, so
    the file of a log that was ended (the log of a removed evidence) stays
    closed and its last line stays the last one.
    """

    def __init__(self, filename: os.PathLike | str, max_bytes: int, encoding: str = "utf-8"):
        super().__init__(filename, maxBytes=max_bytes, backupCount=0, encoding=encoding)
        self._retry_at = 0
        self._failure_reported = False
        self._ended = False

    def emit(self, record: logging.LogRecord) -> None:
        # Called with the lock of the handler held, as close() holds it
        if self._ended:
            return
        super().emit(record)

    def close(self) -> None:
        self.acquire()
        try:
            self._ended = True
            super().close()
        finally:
            self.release()

    def shouldRollover(self, record: logging.LogRecord) -> bool:
        if not super().shouldRollover(record):
            return False
        size = self.stream.tell()
        # Not an empty file, and after a failed rotation not at every record
        return size > 0 and size >= self._retry_at

    def doRollover(self) -> None:
        size = 0
        if self.stream:
            size = self.stream.tell()
            self.stream.close()
            self.stream = None
        error: Optional[OSError] = None
        try:
            _keep_under_next_number(self.baseFilename)
        except OSError as exc:
            error = exc
        if not self.delay:
            self.stream = self._open()
        if error is None:
            self._retry_at = 0
            self._failure_reported = False
            return
        self._retry_at = size + max(1, self.maxBytes // 10)
        if not self._failure_reported:
            self._failure_reported = True
            get_logger("core.logging").warning(
                "Could not start a new file for the log %s (%s: %s). The log continues in the same file.",
                self.baseFilename, type(error).__name__, error,
            )


def configure_logging(
    log_dir: Path,
    level: int = logging.INFO,
    max_bytes: int = 50 * 1024 * 1024,  # 50 MB default
) -> Logger:
    """
    Configure the root logger with console and file handlers.

    Args:
        log_dir: Directory for log files
        level: Logging level (default: INFO)
        max_bytes: Size at which a new log file is started (default: 50 MB);
            the full files are kept, see ``KeepAllRotatingFileHandler``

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

    file_handler = KeepAllRotatingFileHandler(log_path, max_bytes)
    file_handler.setFormatter(formatter)
    root_logger.addHandler(file_handler)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)

    # A logger outside the "surfsifter" namespace has no handler and is
    # written to the console by the handler of last resort
    if logging.lastResort is not None:
        logging.lastResort.setFormatter(OneLineFormatter("%(message)s"))

    root_logger.debug("Logging configured. File: %s (new file at %d MB, all files kept)",
                      log_path, max_bytes // (1024 * 1024))
    return root_logger


def get_logger(name: Optional[str] = None) -> Logger:
    """Return a child logger under the application namespace."""
    base = logging.getLogger("surfsifter")
    if name:
        return base.getChild(name)
    return base
