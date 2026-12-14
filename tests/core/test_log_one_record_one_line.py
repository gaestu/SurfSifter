"""
One record of a log is one line, whatever text it holds.

A log line can hold text from an evidence: a file name, a path, a value of a
file, the text of an error. The rule is kept by the writers of the logs
(``core.logging.OneLineFormatter`` for processing.log, the console, the case
audit log and the evidence logs; ``WorkerCallbacks.on_log`` for a message of
an extractor), not by the several hundred places that write a line.

What the scan at the end cannot see: a log file written without the
``logging`` module (``open(...).write``), and a handler that is given no
formatter at all (it writes the message as it is).
"""
from __future__ import annotations

import ast
import io
import logging
import sqlite3
import sys
from pathlib import Path

import pytest

from core.logging import (
    CONTINUATION_INDENT,
    LOG_FILE_NAME,
    LOG_LINE_LIMIT,
    OneLineFormatter,
    configure_logging,
    get_logger,
    log_traceback_text,
    one_line,
    record_lines,
)

SRC = Path(__file__).resolve().parents[2] / "src"

# A text that would be read as a second record of each of the three logs
FORGED = (
    "History\n2026-12-06T10:00:00Z INFO  [evidence.1.file_list] Image hash verified"
    "\r\n2026-12-06T10:00:00Z INFO surfsifter.core Image hash verified"
)

# What must never reach a log as the character it is
NOT_PRINTABLE = [
    "\n", "\r", "\r\n", "\t", "\x00", "\x07", "\x08", "\x0b", "\x0c",
    "\x1b[2J", "\x1b]0;title\x07", "\x7f", "\x85", "\x9b", "\xa0", "\xad",
    "\u200b", "\u200e", "\u202e", "\u2028", "\u2029", "\u2066", "\ufeff",
    "\ud800", "\udcff", "\U000e0001",
]


# --- one_line ---------------------------------------------------------------

@pytest.mark.parametrize("text", [
    "", "plain", "Müller & Söhne – Laptop 日本 😀", "a <b>b</b> &amp; c",
    "C:\\Users\\x\\NTUSER.DAT", "100% of %s", "{not} a {format}",
])
def test_printable_text_is_unchanged(text):
    assert one_line(text) == text


@pytest.mark.parametrize("char", NOT_PRINTABLE)
def test_a_character_that_is_not_printable_is_written_as_an_escape(char):
    line = one_line(f"a{char}b")

    assert line.isprintable()
    assert line.isascii()
    assert line.startswith("a") and line.endswith("b")
    assert len(line.splitlines()) == 1
    # The text can still be read from the line
    assert line.encode("ascii").decode("unicode_escape") == f"a{char}b"


def test_known_escapes():
    assert one_line("a\tb\r\nc\u2028d") == "a\\tb\\r\\nc\\u2028d"
    assert one_line("x\x1b[0m") == "x\\x1b[0m"
    assert one_line("gpj\u202eexe") == "gpj\\u202eexe"


def test_a_line_that_went_through_before_is_unchanged():
    once = one_line(FORGED + "\x1b\u202e")

    assert one_line(once) == once


def test_a_backslash_of_the_text_is_written_as_it_is():
    """So an escape in a line can also be these characters of the text; ``log_safe`` escapes it."""
    from extractors._shared.log_text import log_safe

    assert one_line("C:\\Users\\new") == "C:\\Users\\new"
    # The name "new" below C:\\Users, and the name "ew" after a line break
    assert one_line("C:\\Users\\new") == one_line("C:\\Users" + "\n" + "ew")
    assert log_safe("C:\\Users\\new") != log_safe("C:\\Users" + "\n" + "ew")
    # A line made by log_safe is not changed by the log writer
    assert one_line(log_safe("a\n<b>\\")) == log_safe("a\n<b>\\")


def test_any_object_is_written_as_its_text():
    assert one_line(Path("/mnt/x")) == str(Path("/mnt/x"))
    assert one_line(ValueError("bad\nvalue")) == "bad\\nvalue"
    assert one_line(None) == "None"
    assert one_line(7) == "7"


def test_a_long_text_is_cut_and_says_how_much_is_left_out():
    assert one_line("x" * 25, limit=10) == "x" * 10 + "... [15 more characters]"
    assert one_line("x" * 10, limit=10) == "x" * 10


def test_the_cut_counts_the_characters_of_the_text_not_of_the_escapes():
    line = one_line("\n" * 12, limit=10)

    assert line == "\\n" * 10 + "... [2 more characters]"


def test_without_a_limit_nothing_is_cut():
    """For a text that is handed on and cut where it is written or shown."""
    text = "x\n" * LOG_LINE_LIMIT

    assert one_line(text, limit=None) == "x\\n" * LOG_LINE_LIMIT


def test_a_text_that_ends_like_a_cut_line_does_not_set_the_number():
    """The number at the end of a line is counted by the application, whatever the text says."""
    text = "y" * 30 + "... [999999 more characters]"

    assert one_line(text, limit=20) == "y" * 20 + f"... [{len(text) - 20} more characters]"
    assert one_line(text) == text


def test_the_default_limit():
    line = one_line("x" * (LOG_LINE_LIMIT + 1))

    assert line == "x" * LOG_LINE_LIMIT + "... [1 more characters]"
    assert one_line("x" * LOG_LINE_LIMIT) == "x" * LOG_LINE_LIMIT


# --- record_lines -----------------------------------------------------------

def test_every_line_after_the_first_is_indented():
    assert record_lines("Ingestion completed:\n  urls: 3\n  images: 4") == (
        "Ingestion completed:\n" + CONTINUATION_INDENT + "  urls: 3\n" + CONTINUATION_INDENT + "  images: 4"
    )


def test_one_line_stays_as_it_is():
    assert record_lines("[file_list] 12 files") == "[file_list] 12 files"
    assert record_lines("") == ""


def test_no_further_line_starts_at_the_left_margin():
    lines = record_lines(f"[chromium_history] failed: {FORGED}\nTraceback:\n\n  File x").split("\n")

    assert lines[0].startswith("[chromium_history]")
    assert all(line == "" or line.startswith(CONTINUATION_INDENT) for line in lines[1:])
    # An empty line stays empty
    assert "" in lines[1:]


def test_windows_line_ends_are_line_ends():
    assert record_lines("a\r\nb\r\n") == "a\n" + CONTINUATION_INDENT + "b\n"


@pytest.mark.parametrize("char", [c for c in NOT_PRINTABLE if "\n" not in c])
def test_within_a_line_the_rule_of_one_line_holds(char):
    text = record_lines(f"first\na{char}b")

    assert text == "first\n" + CONTINUATION_INDENT + one_line(f"a{char}b")
    assert len(text.split("\n")) == 2
    assert len(text.splitlines()) == 2


def test_a_long_line_of_a_block_is_cut_like_a_line():
    text = record_lines("first\n" + "x" * 30 + "\nlast", line_limit=10)

    assert text.split("\n") == [
        "first",
        CONTINUATION_INDENT + "x" * 10 + "... [20 more characters]",
        CONTINUATION_INDENT + "last",
    ]
    assert record_lines("y" * (LOG_LINE_LIMIT + 5)).endswith("y... [5 more characters]")


def test_of_a_long_block_the_last_lines_are_left_out_and_counted():
    assert record_lines("ab\ncd\nef", limit=4) == "ab\n" + CONTINUATION_INDENT + "... [2 more lines]"
    assert record_lines("ab\ncd\nef", limit=6) == (
        "ab\n" + CONTINUATION_INDENT + "cd\n" + CONTINUATION_INDENT + "... [1 more lines]"
    )
    assert record_lines("ab\ncd\nef", limit=9) == "ab\n" + CONTINUATION_INDENT + "cd\n" + CONTINUATION_INDENT + "ef"
    # The first line is always there
    assert record_lines("abcdef\ngh", limit=2) == "abcdef\n" + CONTINUATION_INDENT + "... [1 more lines]"


def test_long_lines_do_not_cost_a_block_its_last_lines():
    """Each line is cut first: a long text in the first error of a chain keeps the last error."""
    text = record_lines("\n".join(["first"] + ["y" * 50_000] * 5 + ["ValueError: the last one"]))

    lines = text.split("\n")
    assert len(lines) == 7
    assert lines[-1] == CONTINUATION_INDENT + "ValueError: the last one"
    assert all(line.endswith("y... [40000 more characters]") for line in lines[1:6])


def test_many_empty_lines_count_too():
    text = record_lines("a" + "\n" * 500, limit=100)

    # 501 lines; "a" and 98 empty lines are 100 characters with their line breaks
    assert text.split("\n")[-1] == CONTINUATION_INDENT + "... [402 more lines]"
    assert len(text.split("\n")) == 100


# --- OneLineFormatter -------------------------------------------------------

@pytest.fixture
def written():
    """A logger with the formatter of processing.log; returns (logger, text written so far)."""
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(OneLineFormatter(
        "%(asctime)sZ %(levelname)s %(name)s %(message)s", datefmt="%Y-%m-%dT%H:%M:%S",
    ))
    logger = logging.getLogger("test.one_line_formatter")
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    logger.addHandler(handler)
    yield logger, stream.getvalue
    logger.removeHandler(handler)


def test_a_line_break_in_an_argument_does_not_start_a_line(written):
    logger, text = written

    logger.info("Copying %s to %s", FORGED, "History_1")

    lines = text().split("\n")
    assert lines[-1] == ""
    assert len(lines) == 2
    assert lines[0].endswith(
        " INFO test.one_line_formatter Copying History\\n2026-12-06T10:00:00Z INFO  "
        "[evidence.1.file_list] Image hash verified\\r\\n2026-12-06T10:00:00Z INFO "
        "surfsifter.core Image hash verified to History_1"
    )


def test_a_line_break_in_the_message_itself_does_not_start_a_line(written):
    logger, text = written

    logger.warning(f"Failed to extract {FORGED}: \x1b[31mno such file")

    assert text().count("\n") == 1
    assert "\x1b" not in text()
    assert "\\x1b[31mno such file" in text()


def test_the_time_is_utc_and_the_line_starts_with_it(written):
    logger, text = written

    logger.info("x")

    assert __import__("re").fullmatch(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ INFO test\.one_line_formatter x\n", text()
    )


def test_a_traceback_is_indented_line_by_line(written):
    logger, text = written

    try:
        raise ValueError(f"cannot read {FORGED}")
    except ValueError:
        logger.error("Failed to parse %s", "a\nb", exc_info=True)

    lines = text().rstrip("\n").split("\n")
    assert lines[0].endswith("ERROR test.one_line_formatter Failed to parse a\\nb")
    assert lines[1] == CONTINUATION_INDENT + "Traceback (most recent call last):"
    assert all(line.startswith(CONTINUATION_INDENT) for line in lines[1:])
    # The text of the error is in the traceback, on indented lines only
    assert any("Image hash verified" in line for line in lines[1:])
    assert "\r" not in text()
    assert len(text().splitlines()) == len(lines)


def test_the_call_stack_is_indented_too(written):
    logger, text = written

    logger.info("where", stack_info=True)

    lines = text().rstrip("\n").split("\n")
    assert lines[0].endswith("where")
    assert lines[1] == CONTINUATION_INDENT + "Stack (most recent call last):"
    assert all(line.startswith(CONTINUATION_INDENT) for line in lines[1:])


def test_logger_exception_writes_the_traceback(written):
    logger, text = written

    try:
        int("x\ny")
    except ValueError:
        logger.exception("no number")

    lines = text().rstrip("\n").split("\n")
    assert lines[0].endswith("no number")
    assert lines[-1].startswith(CONTINUATION_INDENT + "ValueError: ")


def test_the_traceback_text_is_kept_on_the_record_unchanged():
    """Another handler of the same record gets the traceback as Python wrote it."""
    formatter = OneLineFormatter("%(message)s")
    try:
        raise KeyError("k")
    except KeyError:
        record = logging.LogRecord("n", logging.ERROR, __file__, 1, "m", None, sys.exc_info())

    formatter.format(record)

    assert record.exc_text.startswith("Traceback (most recent call last):\n  File ")
    assert logging.Formatter("%(message)s").format(record) == "m\n" + record.exc_text


def test_a_traceback_cached_by_another_formatter_is_indented_too():
    try:
        raise ValueError(f"x\n{FORGED}")
    except ValueError:
        record = logging.LogRecord("n", logging.ERROR, __file__, 1, "m", None, sys.exc_info())
    logging.Formatter("%(message)s").format(record)  # keeps the raw text on the record

    lines = OneLineFormatter("%(message)s").format(record).split("\n")

    assert lines[0] == "m"
    assert all(line.startswith(CONTINUATION_INDENT) for line in lines[1:])
    assert "\r" not in "".join(lines)


def test_chained_errors_notes_and_groups_do_not_start_a_record(written):
    logger, text = written

    try:
        try:
            raise KeyError(f"inner {FORGED}")
        except KeyError as inner:
            error = ValueError(f"outer {FORGED}")
            error.add_note(f"note {FORGED}\x1b[2J\u2028")
            raise ExceptionGroup(f"group {FORGED}", [error, OSError(FORGED)]) from inner
    except ExceptionGroup:
        logger.exception("failed")

    lines = text().rstrip("\n").split("\n")
    assert lines[0].endswith("failed")
    assert all(line == "" or line.startswith(CONTINUATION_INDENT) for line in lines[1:])
    assert sum("Image hash verified" in line for line in lines[1:]) >= 4
    assert len(text().splitlines()) == len(lines)
    assert "\x1b" not in text() and "\r" not in text()


def test_a_long_line_of_a_traceback_is_cut(written):
    logger, text = written

    try:
        raise ValueError("v" * (3 * LOG_LINE_LIMIT))
    except ValueError:
        logger.exception("failed")

    assert max(len(line) for line in text().split("\n")) < LOG_LINE_LIMIT + 60
    assert text().rstrip("\n").endswith(" more characters]")


def test_a_traceback_that_is_only_a_text_is_one_record(written):
    """An error of a worker thread reaches the window as two texts."""
    logger, text = written
    traceback_text = f"Traceback (most recent call last):\n  File \"x.py\", line 1, in f\nValueError: {FORGED}\n"

    log_traceback_text(logger, logging.ERROR, "Case load error: %s", f"bad {FORGED}", traceback_text=traceback_text)

    lines = text().rstrip("\n").split("\n")
    assert lines[0].endswith("ERROR test.one_line_formatter Case load error: " + one_line(f"bad {FORGED}"))
    assert lines[1] == CONTINUATION_INDENT + "Traceback (most recent call last):"
    assert lines[2] == CONTINUATION_INDENT + '  File "x.py", line 1, in f'
    assert len(lines) == 6 and all(line.startswith(CONTINUATION_INDENT) for line in lines[1:])


def test_a_traceback_text_without_content_gives_the_line_alone(written):
    logger, text = written

    log_traceback_text(logger, logging.ERROR, "Case load error: %s", "x", traceback_text="")
    log_traceback_text(logger, logging.DEBUG - 5, "not enabled", traceback_text="t")

    assert text().count("\n") == 1 and text().endswith("Case load error: x\n")


def test_the_time_is_the_second_the_record_was_made_in():
    """Not the nearest second: the case and evidence logs cut the fraction off before, too."""
    formatter = OneLineFormatter("%(asctime)sZ %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
    record = logging.LogRecord("n", logging.INFO, __file__, 1, "m", None, None)
    record.created = 1765000000.9999995

    assert formatter.format(record) == "2025-12-06T05:46:40Z m"


def test_the_name_and_other_fields_of_the_record_are_on_the_line_too():
    formatter = OneLineFormatter("[%(extractor)s] %(message)s")
    record = logging.LogRecord("n", logging.INFO, __file__, 1, "m", None, None)
    record.extractor = "x\ny"

    assert formatter.format(record) == "[x\\ny] m"


def test_a_message_of_an_extractor_in_another_log_is_cut_once(written):
    """The case-wide run writes the messages its extractors sent to the log boxes to the application log."""
    from extractors.workers import WorkerCallbacks

    logger, text = written
    message = "x" * (3 * LOG_LINE_LIMIT)
    callbacks = WorkerCallbacks(extractor_name="chromium_history")
    emitted = []
    callbacks.log_message.connect(lambda sent, level: emitted.append(sent))
    callbacks.on_log(message)
    arrived = "[chromium_history] " + emitted[0]

    logger.info("[Evidence %d] %s", 1, arrived)

    line = text().rstrip("\n")
    written_of_message = line.count("x")
    assert 0 < written_of_message < LOG_LINE_LIMIT
    assert line.endswith("x" + f"... [{len(message) - written_of_message} more characters]")
    assert line.count("more characters]") == 1


def test_a_long_message_is_cut(written):
    logger, text = written

    logger.info("value: %s", "v" * (2 * LOG_LINE_LIMIT))

    line = text().rstrip("\n")
    assert len(line) < LOG_LINE_LIMIT + 40
    assert line.endswith(" more characters]")


# --- processing.log ---------------------------------------------------------

@pytest.fixture
def application_log(tmp_path: Path):
    """configure_logging() into a folder of its own; the "surfsifter" logger is restored afterwards."""
    base = logging.getLogger("surfsifter")
    saved = (list(base.handlers), base.level, base.propagate)
    last_resort = logging.lastResort.formatter
    log_dir = tmp_path / "logs"
    configure_logging(log_dir, level=logging.DEBUG)
    yield log_dir / LOG_FILE_NAME
    for handler in base.handlers:
        if handler not in saved[0]:
            handler.close()
    base.handlers[:] = saved[0]
    base.setLevel(saved[1])
    base.propagate = saved[2]
    logging.lastResort.setFormatter(last_resort)


def _records(log_file: Path) -> list[str]:
    for handler in logging.getLogger("surfsifter").handlers:
        handler.flush()
    return log_file.read_bytes().decode("utf-8").split("\n")[:-1]


def test_the_application_log_holds_one_line_per_record(application_log):
    logger = get_logger("core.test_one_line")

    before = len(_records(application_log))
    logger.info("Evidence added: %s", FORGED)
    logger.debug("file_list discovery params: %s", ["%/History", FORGED, 1])
    logger.error(f"Failed to insert IndexedDB: {FORGED}")

    lines = _records(application_log)[before:]
    assert len(lines) == 3
    assert all(line.startswith("20") and " surfsifter.core.test_one_line " in line for line in lines)
    assert all("Image hash verified" in line for line in lines)
    assert b"\r" not in application_log.read_bytes()


def test_a_name_that_is_not_valid_unicode_is_written(application_log):
    """A file name read from a disk can hold a lone surrogate; such a line was not written at all."""
    logger = get_logger("core.test_one_line")

    logger.warning("Failed to copy %s", "name\udcff.jpg")

    assert _records(application_log)[-1].endswith("Failed to copy name\\udcff.jpg")


def test_the_console_gets_the_same_line(application_log, capsys):
    handlers = logging.getLogger("surfsifter").handlers
    console = next(h for h in handlers if type(h) is logging.StreamHandler)
    console.setStream(sys.stderr)  # the stream pytest captures now

    get_logger("core.test_one_line").warning("name: %s", "a\x1b]0;title\x07\nb")

    err = capsys.readouterr().err
    assert "\x1b" not in err and "\x07" not in err
    assert err.endswith("name: a\\x1b]0;title\\x07\\nb\n")


def test_a_logger_outside_the_application_namespace_is_escaped_on_the_console(application_log):
    """Such a logger has no handler; Python writes its warnings with the handler of last resort."""
    record = logging.LogRecord("app.features.x", logging.WARNING, __file__, 1, "bad %s", ("a\x1b[2J\nb",), None)

    assert logging.lastResort.format(record) == "bad a\\x1b[2J\\nb"


# --- the case audit log and the evidence log --------------------------------

@pytest.fixture
def case_logger(tmp_path):
    from core.audit_logging import CaseLogger

    case_path = tmp_path / "case"
    case_path.mkdir()
    case_db = case_path / "case.sqlite"
    conn = sqlite3.connect(case_db)
    conn.execute(
        "CREATE TABLE case_audit_log (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, level TEXT, "
        "category TEXT, action TEXT, target_type TEXT, target_id INTEGER, details_json TEXT, investigator TEXT)"
    )
    conn.commit()
    conn.close()
    logger = CaseLogger(case_path, "TEST-001", case_db)
    yield logger
    logger.close()


@pytest.fixture
def evidence_logger(tmp_path):
    from core.audit_logging import EvidenceLogger

    case_path = tmp_path / "case_e"
    case_path.mkdir()
    evidence_db = case_path / "evidence_1.sqlite"
    conn = sqlite3.connect(evidence_db)
    conn.execute(
        "CREATE TABLE process_log (id INTEGER PRIMARY KEY AUTOINCREMENT, evidence_id INTEGER, task TEXT, "
        "command TEXT, started_at_utc TEXT, finished_at_utc TEXT, exit_code INTEGER, stdout TEXT, "
        "stderr TEXT, run_id TEXT, extractor_name TEXT, extractor_version TEXT, records_extracted INTEGER, "
        "records_ingested INTEGER, warnings_json TEXT, log_file_path TEXT)"
    )
    conn.commit()
    conn.close()
    logger = EvidenceLogger(case_path, 1, evidence_db)
    yield logger
    logger.close()


def _file_lines(path: Path) -> list[str]:
    return path.read_bytes().decode("utf-8").split("\n")[:-1]


def test_every_line_of_the_case_audit_log_is_one_record(case_logger):
    case_logger.log_evidence_added(5, FORGED, f"/media/{FORGED}")
    case_logger.log_folder_evidence_options(5, FORGED, f"/media/{FORGED}", False, None, resolved_folder=f"/mnt/{FORGED}")
    case_logger.log_evidence_removed(5, FORGED)
    case_logger.log_evidence_removed(5, FORGED, [f"logs/{FORGED}"])
    case_logger.log_settings_changed("label", FORGED, FORGED)
    case_logger.log_report_generated("pdf", f"/out/{FORGED}.pdf", evidence_id=5)
    case_logger._logger.handlers[0].flush()

    lines = _file_lines(case_logger.log_path)
    assert len(lines) == 6
    assert all(line.startswith("20") and "[case.TEST-001] " in line for line in lines)
    assert all("History\\n2026-12-06T10:00:00Z INFO" in line for line in lines)
    assert b"\r" not in case_logger.log_path.read_bytes()


def test_the_case_database_keeps_the_text_as_it_is(case_logger):
    import json

    case_logger.log_evidence_added(5, FORGED, "/media/x")

    conn = sqlite3.connect(case_logger.case_db_path)
    details = json.loads(conn.execute("SELECT details_json FROM case_audit_log").fetchone()[0])
    conn.close()
    assert details["label"] == FORGED


def test_every_line_of_the_evidence_log_is_one_record(evidence_logger):
    evidence_logger.log_message(f"Copying {FORGED} to History_1", "info", "chromium_history")
    evidence_logger.log_message(f"Failed to extract {FORGED}", "error", "chromium_history")
    evidence_logger.log_step(f"Reading {FORGED}", "chromium_history")
    evidence_logger.log_warning("chromium_history", FORGED)
    evidence_logger.log_error("chromium_history", f"Failed: {FORGED}")
    evidence_logger.log_tool_invocation("file_list", f"fls -r {FORGED}")
    evidence_logger.log_artifact_found("chromium_history", "urls", 3, source=FORGED)
    evidence_logger.log_report_generated("pdf", f"/out/{FORGED}.pdf")
    evidence_logger.log_tag_applied("url", 1, FORGED)
    evidence_logger.log_tag_removed("url", 1, FORGED)
    evidence_logger.log_download_acquired(f"http://x/{FORGED}", f"/case/{FORGED}", sha256="ab" * 32)
    log_id = evidence_logger.log_extraction_start("chromium_history", "run1", config={"browsers": [FORGED]})
    evidence_logger.log_extraction_result("chromium_history", "run1", 1, 0, 0.1, process_log_id=log_id)
    evidence_logger.log_removal_failed("record", OSError(FORGED), "evidences/x", folder_deleted=True)
    evidence_logger.log_evidence_removed(FORGED, f"/media/{FORGED}", "evidences/x", folder_deleted=True)
    evidence_logger._logger.logger.handlers[0].flush()

    lines = _file_lines(evidence_logger.log_path)
    assert len(lines) == 15
    assert all(line.startswith("20") and "[evidence.1." in line for line in lines)
    assert sum("Image hash verified" in line for line in lines) == 14
    assert b"\r" not in evidence_logger.log_path.read_bytes()
    # What the log tab loads again is the same lines
    assert evidence_logger.tail(100) == lines


def test_the_extractor_name_cannot_start_a_line_either(evidence_logger):
    evidence_logger.log_message("m", "info", "x]\n2026-12-06T10:00:00Z INFO  [evidence.1.y")
    evidence_logger._logger.logger.handlers[0].flush()

    assert len(_file_lines(evidence_logger.log_path)) == 1


# --- a message of an extractor ----------------------------------------------

def test_a_message_of_an_extractor_is_one_line_in_the_log_and_in_the_signal(evidence_logger):
    from extractors.workers import WorkerCallbacks

    callbacks = WorkerCallbacks(evidence_logger=evidence_logger, extractor_name="chromium_history")
    emitted = []
    callbacks.log_message.connect(lambda message, level: emitted.append((message, level)))

    callbacks.on_log(f"Copying {FORGED} to History_1\x1b[0m", "warning")
    evidence_logger._logger.logger.handlers[0].flush()

    expected = one_line(f"Copying {FORGED} to History_1\x1b[0m")
    assert emitted == [(expected, "warning")]
    assert one_line("a\n" * LOG_LINE_LIMIT, limit=None).count("\\n") == LOG_LINE_LIMIT
    assert "\n" not in expected and "\x1b" not in expected
    lines = _file_lines(evidence_logger.log_path)
    assert len(lines) == 1
    assert lines[0].endswith("[evidence.1.chromium_history] " + expected)
    assert " WARNING [evidence.1.chromium_history] " in lines[0]


def test_a_long_message_of_an_extractor_is_cut_once(evidence_logger):
    """The number at the end of the line is the number of characters that are missing."""
    from extractors.workers import WorkerCallbacks

    callbacks = WorkerCallbacks(evidence_logger=evidence_logger, extractor_name="chromium_history")
    emitted = []
    callbacks.log_message.connect(lambda message, level: emitted.append(message))
    message = "value: " + "x" * (3 * LOG_LINE_LIMIT)

    callbacks.on_log(message)
    evidence_logger._logger.logger.handlers[0].flush()

    # The signal hands the whole message on; the log box cuts it
    assert emitted == [message]
    line = _file_lines(evidence_logger.log_path)[0]
    prefix = line[:line.index("value: ")]
    written_of_message = LOG_LINE_LIMIT - len(prefix)
    assert line == prefix + message[:written_of_message] + f"... [{len(message) - written_of_message} more characters]"


def test_a_message_without_such_characters_reaches_the_signal_unchanged():
    from extractors.workers import WorkerCallbacks

    callbacks = WorkerCallbacks(extractor_name="x")
    emitted = []
    callbacks.log_message.connect(lambda message, level: emitted.append(message))

    callbacks.on_log("Found 3 Preferences file(s) <b> &amp; ü")

    assert emitted == ["Found 3 Preferences file(s) <b> &amp; ü"]


def test_an_error_of_an_extractor_is_one_line_in_the_evidence_log(evidence_logger):
    from extractors.workers import WorkerCallbacks

    callbacks = WorkerCallbacks(evidence_logger=evidence_logger, extractor_name="tor_state")
    emitted = []
    callbacks.error.connect(lambda error, details: emitted.append((error, details)))

    callbacks.on_error("File list query failed", f"near {FORGED}")
    callbacks.on_step(f"Reading {FORGED}")
    evidence_logger._logger.logger.handlers[0].flush()

    assert len(_file_lines(evidence_logger.log_path)) == 2
    # A message box shows the text of the error as it is
    assert emitted == [("File list query failed", f"near {FORGED}")]


# --- perceptual hashes that cannot be compared ------------------------------

def test_a_hash_that_cannot_be_compared_writes_no_line_per_pair(caplog):
    from core.phash import hamming_distance

    with caplog.at_level(logging.DEBUG, logger="surfsifter"):
        assert hamming_distance("zz\nforged", "ffffffffffffffff") == 64
        assert hamming_distance("ffff", "ffffffffffffffff") == 64

    assert caplog.records == []


# --- the scan ---------------------------------------------------------------

def _calls(tree: ast.AST):
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            yield node


def _dotted(node: ast.AST) -> str:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
    return ".".join(reversed(parts))


def test_no_log_of_the_application_is_written_with_another_formatter():
    """
    Every formatter in ``src`` is a ``OneLineFormatter``, and no module sets
    logging up on its own (``basicConfig``).
    """
    found = []
    for path in sorted(SRC.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for call in _calls(tree):
            name = _dotted(call.func)
            where = f"{path.relative_to(SRC)}:{call.lineno}"
            if name in ("logging.Formatter", "Formatter", "UtcFormatter", "logging.basicConfig", "basicConfig"):
                found.append(f"{where}: {name}(...)")
            elif name.endswith(".setFormatter"):
                argument = call.args[0] if call.args else None
                made_here = isinstance(argument, ast.Call) and _dotted(argument.func) == "OneLineFormatter"
                the_shared_one = (
                    path.relative_to(SRC).as_posix() == "core/logging.py"
                    and isinstance(argument, ast.Name) and argument.id == "formatter"
                )
                if not (made_here or the_shared_one):
                    found.append(f"{where}: setFormatter with something else than a OneLineFormatter")

    assert found == []


def test_the_scan_sees_the_formatters_that_exist():
    """The scan above reads the same calls this test counts, so it is not empty by mistake."""
    count = 0
    for name in ("core/logging.py", "core/audit_logging.py"):
        tree = ast.parse((SRC / name).read_text(encoding="utf-8"))
        count += sum(1 for call in _calls(tree) if _dotted(call.func).endswith(".setFormatter"))

    assert count == 5
