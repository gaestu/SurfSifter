"""
No log file is deleted: a log that is full starts a new file and keeps the old one.

The application log (processing.log), the case audit log and the evidence
logs are written by ``core.logging.KeepAllRotatingFileHandler``. The full
file gets the next free number as ending and keeps that name; no file is
deleted or replaced. ``RotatingFileHandler`` with a ``backupCount`` removed
the oldest file at a rotation.

The scans at the end read the source: every log file is written by that
handler, and no code that the second scan finds deletes a log file or the
``logs`` folder, or moves a log file away. **Remove Evidence** keeps the log
files of the evidence it removes (versions up to 0.5.0-beta deleted them).
The second scan follows a log name within one module only. What it does not
see:

- a file moved, renamed or copied onto a log file (only the source of
  ``os.replace``, ``os.rename``, ``shutil.move``, ``QFile.rename``,
  ``Path.replace`` and ``Path.rename`` is read; ``shutil.copy*`` is not
  read);
- a delete through a helper of another module (other than the helpers in
  ``_DELETE_HELPERS``, such as ``core.safe_io.unlink_no_follow``), or a
  log name that is built in another module and passed in;
- ``QDir(folder).remove(name)`` (one argument, as ``list.remove``), and
  ``QDir(folder).rmdir(name)`` where only ``name`` names the ``logs``
  folder;
- a call that names the file by keyword (``os.unlink(path=…)``,
  ``shutil.rmtree(path=…)``) or calls the method on the class
  (``Path.unlink(path)``);
- an external program (``subprocess``);
- a log that is emptied by opening it for writing or by ``truncate``;
- a delete of a folder that holds the logs where no log name appears (no
  such place is known: Import Case with Overwrite renames the case folder
  it replaces and keeps it, since #179).

``test_the_delete_scan_does_not_see_its_limits`` holds these cases.
"""
from __future__ import annotations

import ast
import logging
import os
import re
import sqlite3
from pathlib import Path

import pytest

from core.logging import (
    LOG_FILE_NAME,
    KeepAllRotatingFileHandler,
    OneLineFormatter,
    configure_logging,
)

SRC = Path(__file__).resolve().parents[2] / "src"

# Each record below is one line of 100 bytes, so ten of them fill a file
LINE = 100
SIZE = 10 * LINE


def _message(number: int) -> str:
    return f"record {number:05d} ".ljust(LINE - 1, "x")


@pytest.fixture
def log(tmp_path: Path):
    """A logger that writes ``tmp_path/logs/test.log`` with a new file at 1000 bytes."""
    folder = tmp_path / "logs"
    folder.mkdir()
    handler = KeepAllRotatingFileHandler(folder / "test.log", SIZE)
    handler.setFormatter(OneLineFormatter("%(message)s"))
    logger = logging.getLogger(f"test.kept.{id(handler)}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(handler)
    yield logger, folder / "test.log"
    handler.close()
    logger.removeHandler(handler)


def _write(logger: logging.Logger, first: int, count: int) -> None:
    for number in range(first, first + count):
        logger.info(_message(number))


def _numbered(log_file: Path) -> list[Path]:
    """The kept files of a log, the oldest first."""
    files = [p for p in log_file.parent.iterdir() if p.name.startswith(log_file.name + ".")]
    return sorted(files, key=lambda p: int(p.name.rsplit(".", 1)[1]))


def _all_lines(log_file: Path) -> list[str]:
    lines = []
    for path in [*_numbered(log_file), log_file]:
        lines.extend(path.read_text(encoding="utf-8").splitlines())
    return lines


# --- the handler ------------------------------------------------------------

def test_a_full_file_is_kept_under_the_next_number(log):
    logger, log_file = log

    _write(logger, 0, 25)

    assert [p.name for p in _numbered(log_file)] == ["test.log.1", "test.log.2"]
    assert log_file.exists()


def test_no_record_is_lost_and_the_order_is_the_order_of_the_numbers(log):
    logger, log_file = log

    _write(logger, 0, 137)

    assert _all_lines(log_file) == [_message(number) for number in range(137)]


def test_more_files_than_any_backup_count_are_all_kept(log):
    """The old counts were 5 (case and evidence logs) and 10 (application log)."""
    logger, log_file = log

    _write(logger, 0, 400)

    kept = _numbered(log_file)
    assert len(kept) >= 40
    assert [p.name for p in kept] == [f"test.log.{n}" for n in range(1, len(kept) + 1)]
    assert _all_lines(log_file)[0] == _message(0)


def test_a_kept_file_is_not_changed_by_later_rotations(log):
    logger, log_file = log
    _write(logger, 0, 15)
    first = log_file.with_name("test.log.1")
    content = first.read_bytes()
    identity = (first.stat().st_ino, first.stat().st_mtime_ns)

    _write(logger, 15, 100)

    assert first.read_bytes() == content
    assert (first.stat().st_ino, first.stat().st_mtime_ns) == identity


def test_no_file_is_larger_than_the_size(log):
    logger, log_file = log

    _write(logger, 0, 95)

    assert all(p.stat().st_size <= SIZE for p in [*_numbered(log_file), log_file])


def test_the_files_of_an_earlier_version_stay_and_the_numbers_go_on_after_them(log):
    """Up to this change the numbers went the other way (``.1`` the newest) and ended at 5 or 10."""
    logger, log_file = log
    old = {}
    for number in range(1, 6):
        path = log_file.with_name(f"test.log.{number}")
        path.write_text(f"old file {number}\n", encoding="utf-8")
        old[path] = path.read_bytes()

    _write(logger, 0, 25)

    assert {path: path.read_bytes() for path in old} == old
    assert [p.name for p in _numbered(log_file)][5:] == ["test.log.6", "test.log.7"]
    assert log_file.with_name("test.log.6").read_text(encoding="utf-8").startswith(_message(0))


def test_the_next_number_is_the_one_after_the_highest(log):
    """A number that is free below the highest one is not used: a higher number is a later file."""
    logger, log_file = log
    log_file.with_name("test.log.2").write_text("two\n", encoding="utf-8")
    log_file.with_name("test.log.11").write_text("eleven\n", encoding="utf-8")

    _write(logger, 0, 15)

    assert [p.name for p in _numbered(log_file)] == ["test.log.2", "test.log.11", "test.log.12"]


def test_other_files_of_the_folder_do_not_count(log):
    logger, log_file = log
    others = [
        "test.log.bak", "test.log.7.gz", "test.log.-3", "test.log.٣", "test.log.²",
        "test.log.1e3", "other.log.40", "test.log10.50", "xtest.log.60",
    ]
    for name in others:
        log_file.with_name(name).write_text("other\n", encoding="utf-8")

    _write(logger, 0, 15)

    assert log_file.with_name("test.log.1").read_text(encoding="utf-8").startswith(_message(0))
    assert all(log_file.with_name(name).read_text(encoding="utf-8") == "other\n" for name in others)


def test_a_name_that_was_taken_in_the_meantime_is_not_replaced(log, monkeypatch):
    """Another process that writes the same log can take the number between the look and the rename."""
    logger, log_file = log
    taken = log_file.with_name("test.log.1")
    real_listdir = os.listdir

    def listdir_then_taken(folder):
        entries = real_listdir(folder)
        if not taken.exists():
            taken.write_text("of the other process\n", encoding="utf-8")
        return entries

    monkeypatch.setattr("core.logging.os.listdir", listdir_then_taken)

    _write(logger, 0, 15)

    assert taken.read_text(encoding="utf-8") == "of the other process\n"
    assert log_file.with_name("test.log.2").read_text(encoding="utf-8").startswith(_message(0))


def test_a_folder_with_the_name_of_the_next_number_is_left_alone(log):
    logger, log_file = log
    log_file.with_name("test.log.1").mkdir()

    _write(logger, 0, 15)

    assert log_file.with_name("test.log.1").is_dir()
    assert log_file.with_name("test.log.2").is_file()


def test_an_empty_file_is_not_set_aside(tmp_path):
    """A first record that is longer than the size is written; no empty numbered file appears."""
    log_file = tmp_path / "small.log"
    handler = KeepAllRotatingFileHandler(log_file, 50)
    handler.setFormatter(OneLineFormatter("%(message)s"))
    try:
        handler.handle(logging.LogRecord("x", logging.INFO, "", 0, _message(0), None, None))
    finally:
        handler.close()

    assert _numbered(log_file) == []
    assert log_file.read_text(encoding="utf-8") == _message(0) + "\n"


def test_a_closed_handler_does_not_open_its_file_again(log):
    """``FileHandler`` opens the file again for a record that reaches it after close() (#149)."""
    logger, log_file = log
    handler = logger.handlers[0]
    _write(logger, 0, 3)
    handler.close()
    content = log_file.read_bytes()

    handler.handle(logging.LogRecord("x", logging.INFO, "", 0, _message(3), None, None))

    assert handler.stream is None
    assert log_file.read_bytes() == content


def test_the_handler_keeps_no_count_of_files(log):
    logger, _ = log

    assert logger.handlers[0].backupCount == 0


# --- a rotation that fails --------------------------------------------------

def _fail_replace(monkeypatch) -> list[tuple[str, str]]:
    calls = []

    def replace(source, target):
        calls.append((str(source), str(target)))
        raise PermissionError(13, "The process cannot access the file", str(source))

    monkeypatch.setattr("core.logging.os.replace", replace)
    return calls


def test_when_the_file_cannot_be_renamed_the_log_continues_in_it(log, monkeypatch, caplog):
    logger, log_file = log
    _fail_replace(monkeypatch)

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        _write(logger, 0, 40)

    assert _numbered(log_file) == []
    assert log_file.read_text(encoding="utf-8").splitlines() == [_message(n) for n in range(40)]


def test_a_failed_rotation_is_reported_once(log, monkeypatch, caplog):
    logger, log_file = log
    _fail_replace(monkeypatch)

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        _write(logger, 0, 40)

    warnings = [r for r in caplog.records if r.name == "surfsifter.core.logging"]
    assert len(warnings) == 1
    assert str(log_file) in warnings[0].getMessage()
    assert "PermissionError" in warnings[0].getMessage()
    assert "continues in the same file" in warnings[0].getMessage()


def test_a_failed_rotation_is_not_tried_again_at_every_record(log, monkeypatch, caplog):
    """Again when the file has grown by a tenth of the size: here at every record after the tenth."""
    logger, _ = log
    handler = logger.handlers[0]
    handler.maxBytes = 100 * LINE
    calls = _fail_replace(monkeypatch)

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        _write(logger, 0, 150)

    # Full at record 100; then one try per ten records
    assert 4 <= len(calls) <= 6


def test_the_rotation_is_made_up_for_when_the_file_can_be_renamed_again(log, monkeypatch, caplog):
    logger, log_file = log
    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        with monkeypatch.context() as patched:
            _fail_replace(patched)
            _write(logger, 0, 30)
        _write(logger, 30, 30)

    kept = _numbered(log_file)
    assert kept[0].name == "test.log.1"
    assert len(kept[0].read_text(encoding="utf-8").splitlines()) >= 30
    assert _all_lines(log_file) == [_message(n) for n in range(60)]


def test_a_second_failure_after_a_good_rotation_is_reported_again(log, monkeypatch, caplog):
    logger, _ = log
    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        with monkeypatch.context() as patched:
            _fail_replace(patched)
            _write(logger, 0, 30)
        _write(logger, 30, 30)
        _fail_replace(monkeypatch)
        _write(logger, 60, 30)

    assert len([r for r in caplog.records if r.name == "surfsifter.core.logging"]) == 2


def test_a_failed_rotation_leaves_no_empty_file(log, monkeypatch, caplog):
    logger, log_file = log
    _fail_replace(monkeypatch)

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        _write(logger, 0, 40)

    assert [p.name for p in log_file.parent.iterdir()] == ["test.log"]


def test_an_error_that_is_reported_for_a_rename_that_was_done_costs_no_file(log, monkeypatch, caplog):
    """A network file system can do the rename and report an error; the new name then holds the log."""
    logger, log_file = log
    real_replace = os.replace

    def replace_then_error(source, target):
        real_replace(source, target)
        raise FileNotFoundError(2, "No such file or directory", str(source))

    monkeypatch.setattr("core.logging.os.replace", replace_then_error)

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        _write(logger, 0, 60)

    assert len(_numbered(log_file)) >= 3
    assert _all_lines(log_file) == [_message(n) for n in range(60)]


def test_a_folder_that_cannot_be_listed_does_not_lose_a_record(log, monkeypatch, caplog):
    logger, log_file = log

    def listdir(folder):
        raise PermissionError(13, "Permission denied", str(folder))

    monkeypatch.setattr("core.logging.os.listdir", listdir)

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        _write(logger, 0, 25)

    assert log_file.read_text(encoding="utf-8").splitlines() == [_message(n) for n in range(25)]


# --- the three logs ---------------------------------------------------------

@pytest.fixture
def application_log(tmp_path: Path):
    """configure_logging() with a new file at 1000 bytes; the "surfsifter" logger is restored afterwards."""
    base = logging.getLogger("surfsifter")
    saved = (list(base.handlers), base.level, base.propagate)
    last_resort = logging.lastResort.formatter
    log_dir = tmp_path / "app_logs"
    configure_logging(log_dir, level=logging.INFO, max_bytes=SIZE)
    yield log_dir / LOG_FILE_NAME
    for handler in base.handlers:
        if handler not in saved[0]:
            handler.close()
    base.handlers[:] = saved[0]
    base.setLevel(saved[1])
    base.propagate = saved[2]
    logging.lastResort.setFormatter(last_resort)


def _flush_application_log() -> None:
    for handler in logging.getLogger("surfsifter").handlers:
        handler.flush()


def test_the_application_log_keeps_every_file(application_log):
    logger = logging.getLogger("surfsifter.test.kept")

    for number in range(300):
        logger.info("record %05d of the application log", number)
    _flush_application_log()

    kept = _numbered(application_log)
    assert len(kept) > 10
    lines = _all_lines(application_log)
    assert [line.rsplit("record ", 1)[1][:5] for line in lines] == [f"{n:05d}" for n in range(300)]


def test_the_application_log_reports_its_own_failed_rotation_in_itself(application_log, monkeypatch):
    logger = logging.getLogger("surfsifter.test.kept")
    _fail_replace(monkeypatch)

    for number in range(40):
        logger.info("record %05d of the application log", number)
    _flush_application_log()

    lines = application_log.read_text(encoding="utf-8").splitlines()
    assert _numbered(application_log) == []
    assert len([line for line in lines if "record " in line]) == 40
    assert len([line for line in lines if "Could not start a new file for the log" in line]) == 1


def test_the_case_audit_log_keeps_every_file(tmp_path):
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
    case_logger = CaseLogger(case_path, "TEST-001", case_db, max_bytes=SIZE)
    try:
        for number in range(120):
            case_logger.log_evidence_removed(number, f"evidence {number:05d}")
    finally:
        case_logger.close()

    log_file = case_path / "case_audit.log"
    assert len(_numbered(log_file)) > 5
    lines = _all_lines(log_file)
    assert [line.split("Evidence removed: evidence ")[1][:5] for line in lines] == [f"{n:05d}" for n in range(120)]


def test_an_evidence_log_keeps_every_file(tmp_path):
    from core.audit_logging import EvidenceLogger

    case_path = tmp_path / "case"
    case_path.mkdir()
    evidence_logger = EvidenceLogger(case_path, 1, case_path / "evidence_1.sqlite", max_bytes=SIZE)
    other = EvidenceLogger(case_path, 10, case_path / "evidence_10.sqlite", max_bytes=SIZE)
    try:
        for number in range(120):
            evidence_logger.log_message(f"Copying file {number:05d}", "info", "chromium_history")
        other.log_message("the log of another evidence", "info", "chromium_history")
    finally:
        evidence_logger.close()
        other.close()

    log_file = case_path / "logs" / "evidence_1.log"
    assert len(_numbered(log_file)) > 5
    lines = _all_lines(log_file)
    assert [line.split("Copying file ")[1] for line in lines] == [f"{n:05d}" for n in range(120)]
    assert sorted(p.name for p in (case_path / "logs").glob("evidence_10.log*")) == ["evidence_10.log"]


def test_the_settings_have_no_count_of_files_and_an_old_config_file_still_loads(tmp_path):
    """A ``config.yml`` written for an earlier version can still name a backup count."""
    from core.config import LoggingConfig, load_app_config

    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "config.yml").write_text(
        "logging:\n"
        "  app_log_max_mb: 7\n"
        "  app_log_backup_count: 1\n"
        "  case_log_max_mb: 8\n"
        "  case_log_backup_count: 1\n"
        "  evidence_log_max_mb: 9\n"
        "  evidence_log_backup_count: 1\n",
        encoding="utf-8",
    )

    config = load_app_config(tmp_path)

    assert (config.logging.app_log_max_mb, config.logging.case_log_max_mb, config.logging.evidence_log_max_mb) == (7, 8, 9)
    assert not [name for name in LoggingConfig.__dataclass_fields__ if "count" in name]


# --- the scan ---------------------------------------------------------------

def _dotted(node: ast.AST) -> str:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
    return ".".join(reversed(parts))


def _file_handlers(tree: ast.AST):
    """Every call that makes a handler which writes a file, as (line, name)."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = _dotted(node.func)
            if name.rsplit(".", 1)[-1].endswith("FileHandler"):
                yield node.lineno, name


def test_every_log_file_of_the_application_is_written_by_the_handler_that_keeps_all_files():
    """
    No ``RotatingFileHandler``, ``TimedRotatingFileHandler`` or ``FileHandler``
    is made in ``src``, only ``KeepAllRotatingFileHandler``.
    """
    found = []
    for path in sorted(SRC.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for line, name in _file_handlers(tree):
            if name != "KeepAllRotatingFileHandler":
                found.append(f"{path.relative_to(SRC)}:{line}: {name}(...)")

    assert found == []


def test_the_scan_sees_the_handlers_that_exist():
    """The scan above reads the same calls this test counts, so it is not empty by mistake."""
    count = 0
    for name in ("core/logging.py", "core/audit_logging.py"):
        tree = ast.parse((SRC / name).read_text(encoding="utf-8"))
        count += sum(1 for _ in _file_handlers(tree))

    assert count == 3


# --- the scan for code that deletes a log file -------------------------------

# Calls that delete a file or a folder or move a file away, with the argument
# or the object that names what is deleted or moved (of a move only the
# source, not the target). A function of ``os`` or ``shutil`` is
# also found when it is imported by its bare name or the module under another
# name. ``remove`` only as ``os.remove``, ``QFile.remove`` or with no argument
# (``QFile(path).remove()``; ``list.remove`` takes one); ``rename`` and
# ``replace`` only with one positional argument, as ``Path.rename(target)``
# (``str.replace`` takes two, ``datetime.replace`` keywords).
_DELETE_FUNCTIONS = {
    "os.remove", "os.unlink", "os.rmdir", "os.removedirs", "os.rename", "os.renames",
    "os.replace", "shutil.rmtree", "shutil.move",
    "QFile.remove", "QFile.rename", "QFile.moveToTrash",
}
# Helpers of the application that delete a file, by the last part of their name
_DELETE_HELPERS = {"unlink_no_follow"}
_DELETE_METHODS = {"unlink", "rmdir", "rmtree", "removeRecursively", "moveToTrash"}
_MOVE_METHODS = {"rename", "replace"}
_FILE_MODULES = ("os", "shutil")

# A text or a name that points at a log file of a case or at the folder of
# the logs: case_audit.log, logs/evidence_<id>.log, processing.log, and the
# helper that lists the log files of an evidence
_LOG_NAMES = {
    "LOG_FILE_NAME", "log_path", "log_file", "logs_dir", "log_dir", "baseFilename", "evidence_log_files",
}
# ".log" at the end of a name or before a number or a wildcard, not ".login"
_LOG_ENDING = re.compile(r"\.log(?![A-Za-z0-9_])")

# The one place that renames a log file: a full file gets the next number as
# its ending, once; it deletes only the empty file it made itself
_ALLOWED = {("core/logging.py", "_keep_under_next_number")}


def _file_module_names(tree: ast.AST) -> dict:
    """Names of a module that stand for ``os`` and ``shutil`` or one of their functions."""
    names = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name in _FILE_MODULES and alias.asname:
                    names[alias.asname] = alias.name
        elif isinstance(node, ast.ImportFrom) and node.module in _FILE_MODULES:
            for alias in node.names:
                names[alias.asname or alias.name] = f"{node.module}.{alias.name}"
    return names


def _deleted(node: ast.Call, module_names: dict):
    """What the call deletes or moves away (an expression), or None if it is no such call."""
    first, _, rest = _dotted(node.func).partition(".")
    name = module_names.get(first, first) + (f".{rest}" if rest else "")
    if name in _DELETE_FUNCTIONS or name.rsplit(".", 1)[-1] in _DELETE_HELPERS:
        return node.args[0] if node.args else None
    if not isinstance(node.func, ast.Attribute):
        return None
    method = node.func.attr
    if (
        method in _DELETE_METHODS
        or (method == "remove" and not node.args and not node.keywords)
        or (method in _MOVE_METHODS and len(node.args) == 1 and not node.keywords)
    ):
        return node.func.value
    return None


def _mentions_a_log(expression: ast.AST, log_variables: set) -> bool:
    for node in ast.walk(expression):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            text = node.value
            if _LOG_ENDING.search(text) or text.strip("/\\") == "logs" or text.startswith(("logs/", "logs\\")):
                return True
        elif isinstance(node, ast.Name) and (node.id in _LOG_NAMES or node.id in log_variables):
            return True
        elif isinstance(node, ast.Attribute) and node.attr in _LOG_NAMES:
            return True
    return False


def _target_names(target: ast.AST) -> set:
    return {node.id for node in ast.walk(target) if isinstance(node, ast.Name)}


def _log_variables(function: ast.AST, parameters: set) -> set:
    """
    The variables of a function that are set from a log name, also by a loop
    over one, and ``parameters``: those it is given a log name in.
    """
    found: set = set(parameters)
    while True:
        before = len(found)
        for node in ast.walk(function):
            if isinstance(node, ast.Assign):
                value, targets = node.value, node.targets
            elif isinstance(node, (ast.AnnAssign, ast.AugAssign, ast.NamedExpr)) and node.value is not None:
                value, targets = node.value, [node.target]
            elif isinstance(node, (ast.For, ast.AsyncFor, ast.comprehension)):
                value, targets = node.iter, [node.target]
            else:
                continue
            if _mentions_a_log(value, found):
                for target in targets:
                    found |= _target_names(target)
        if len(found) == before:
            return found


def _log_parameters(tree: ast.AST) -> dict:
    """
    The parameters of the functions of a module that another function of the
    module gives a log name in (``_keep_under_next_number(self.baseFilename)``),
    by function.
    """
    functions = [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]
    by_name: dict = {}
    for function in functions:
        by_name.setdefault(function.name, []).append(function)
    parameters: dict = {function: set() for function in functions}
    while True:
        before = sum(len(names) for names in parameters.values())
        for function in functions:
            log_variables = _log_variables(function, parameters[function])
            for call in ast.walk(function):
                if not isinstance(call, ast.Call):
                    continue
                for called in by_name.get(_dotted(call.func).rsplit(".", 1)[-1], []):
                    names = [a.arg for a in [*called.args.posonlyargs, *called.args.args]]
                    if names and names[0] in ("self", "cls") and isinstance(call.func, ast.Attribute):
                        names = names[1:]
                    given = list(zip(names, call.args))
                    given += [(k.arg, k.value) for k in call.keywords if k.arg]
                    for name, value in given:
                        if _mentions_a_log(value, log_variables):
                            parameters[called].add(name)
        if sum(len(names) for names in parameters.values()) == before:
            return parameters


def _log_deletes(tree: ast.AST):
    """(line, function) of every call that deletes a log file or the ``logs`` folder or moves a log file away."""
    parameters = _log_parameters(tree)
    module_names = _file_module_names(tree)
    for function, given in parameters.items():
        log_variables = _log_variables(function, given)
        for node in ast.walk(function):
            if isinstance(node, ast.Call):
                deleted = _deleted(node, module_names)
                if deleted is not None and _mentions_a_log(deleted, log_variables):
                    yield node.lineno, function.name


def test_no_code_deletes_a_log_file():
    """
    No code that the scan finds deletes a log file or the ``logs`` folder,
    or moves a log file away. The log files of a case are kept, also those
    of an evidence that was removed from the case (``logs/evidence_<id>.log``).

    The scan finds such a call when what it deletes or moves away is named
    by a log name (a text with ``.log`` or ``logs``, a name of
    ``_LOG_NAMES``), directly or through a variable, a loop or a parameter
    of a function of the same module that is given a log name.

    What this scan does not see:

    - a file moved, renamed or copied onto a log file (only the source of
      ``os.replace``, ``os.rename``, ``shutil.move``, ``QFile.rename``,
      ``Path.replace`` and ``Path.rename`` is read; ``shutil.copy*`` is not
      read);
    - a delete through a helper of another module (other than the helpers in
      ``_DELETE_HELPERS``, such as ``core.safe_io.unlink_no_follow``), or a
      log name that is built in another module and passed in;
    - ``QDir(folder).remove(name)`` (one argument, as ``list.remove``), and
      ``QDir(folder).rmdir(name)`` where only ``name`` names the ``logs``
      folder;
    - a call that names the file by keyword (``os.unlink(path=…)``,
      ``shutil.rmtree(path=…)``) or calls the method on the class
      (``Path.unlink(path)``);
    - an external program (``subprocess``);
    - a log that is emptied by opening it for writing or by ``truncate``;
    - a delete of a folder that holds the logs where no log name appears (no
      such place is known: Import Case with Overwrite renames the case folder
      it replaces and keeps it, since #179).

    ``test_the_delete_scan_does_not_see_its_limits`` holds these cases.
    """
    found = []
    for path in sorted(SRC.rglob("*.py")):
        relative = path.relative_to(SRC).as_posix()
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for line, function in _log_deletes(tree):
            if (relative, function) not in _ALLOWED:
                found.append(f"{relative}:{line}: {function}()")

    assert found == []


def test_the_delete_scan_finds_a_delete_of_an_evidence_log():
    """The scan above would see the code that Remove Evidence had up to 0.5.0-beta."""
    old_remove_evidence = '''
def _remove_evidence(self, evidence_id, evidence_label):
    evidence_log = self.case_path / "logs" / f"evidence_{evidence_id}.log"
    if evidence_log.exists():
        evidence_log.unlink()
    for rotated_log in self.case_path.glob(f"logs/evidence_{evidence_id}.log.*"):
        rotated_log.unlink()
'''
    others = '''
def clean_logs(case_path):
    shutil.rmtree(case_path / "logs")

def move_the_application_log_away(folder, target):
    path = folder / LOG_FILE_NAME
    os.replace(path, target)

def keep_text(text, started):
    return text.replace("a", "b"), [1].remove(1), started.replace(microsecond=0)

def remove_evidence_folder(case_path, slug, log_files):
    log_files.append("logs/evidence_1.log")
    shutil.rmtree(case_path / "evidences" / slug)

def prune_carved_files(carve_output):
    unused = {".ldb", ".log"}
    for carved in carve_output.rglob("*"):
        if carved.suffix in unused:
            carved.unlink()

def _drop(path):
    path.unlink()

def drop_case_log(case_path):
    _drop(case_path / "case_audit.log")

def drop_evidence_logs(case_path, evidence_id):
    for path in evidence_log_files(case_path, evidence_id):
        path.unlink()

def drop_the_logs_folder(case_path):
    QDir(str(case_path / "logs")).removeRecursively()
    QFile.remove(str(case_path / "case_audit.log"))

def drop_through_a_safe_helper(case_path):
    unlink_no_follow(case_path / "logs" / "evidence_1.log", containment_root=case_path)

def keep_a_login(settings_path, items):
    settings_path.with_name("x.login").unlink()
    items.remove()
'''
    bare_imports = '''
from os import unlink
from shutil import rmtree as remove_tree
import os as system

def drop_logs(case_path):
    unlink(case_path / "case_audit.log")
    remove_tree(case_path / "logs")
    system.remove(case_path / LOG_FILE_NAME)
'''

    assert [function for _line, function in _log_deletes(ast.parse(old_remove_evidence))] == [
        "_remove_evidence", "_remove_evidence",
    ]
    assert [function for _line, function in _log_deletes(ast.parse(others))] == [
        "clean_logs", "move_the_application_log_away", "_drop", "drop_evidence_logs",
        "drop_the_logs_folder", "drop_the_logs_folder", "drop_through_a_safe_helper",
    ]
    assert [function for _line, function in _log_deletes(ast.parse(bare_imports))] == ["drop_logs"] * 3


def test_the_delete_scan_does_not_see_its_limits():
    """
    This test documents the limits of the scan (the list at
    ``test_no_code_deletes_a_log_file``): none of these is found. When the
    scan learns one of them, turn its assertion around and take it out of
    the list.
    """
    limits = {
        "moved onto a log": '''
def f(self, tmp):
    tmp.replace(self.log_path)
''',
        "os.replace onto a log": '''
def f(src, case_path):
    os.replace(src, case_path / "case_audit.log")
''',
        "shutil.move onto a log": '''
def f(src, case_path):
    shutil.move(src, case_path / "logs" / "evidence_1.log")
''',
        "copied onto a log": '''
def f(src, case_path):
    shutil.copy2(src, case_path / "case_audit.log")
    shutil.copyfile(src, case_path / "logs" / "evidence_1.log")
''',
        "helper of another module": '''
def f(case_path):
    file_tools.delete_file(case_path / "case_audit.log")
''',
        "QDir.remove and QDir.rmdir by name": '''
def f(case_path, logs_dir):
    QDir(str(logs_dir)).remove("evidence_1.log")
    QDir(str(case_path)).rmdir("logs")
''',
        "keyword argument": '''
def f(case_path):
    os.unlink(path=case_path / "case_audit.log")
''',
        "method on the class": '''
def f(case_path):
    Path.unlink(case_path / "case_audit.log")
''',
        "log name from another module": '''
def f():
    p = paths.case_audit_file()
    p.unlink()
''',
        "external program": '''
def f(case_path):
    subprocess.run(["rm", "-rf", str(case_path / "logs")])
''',
        "emptied": '''
def f(case_path, log_path):
    open(case_path / "case_audit.log", "w").close()
    with open(log_path, "r+") as log:
        log.truncate(0)
''',
        "folder without a log name": '''
def f(dest_case_folder):
    shutil.rmtree(dest_case_folder)
''',
    }

    assert {name: list(_log_deletes(ast.parse(code))) for name, code in limits.items()} == {
        name: [] for name in limits
    }


def test_the_delete_scan_sees_the_rename_of_a_full_log_file():
    """The one allowed place is found by the scan, so the list of exceptions is not empty by mistake."""
    tree = ast.parse((SRC / "core" / "logging.py").read_text(encoding="utf-8"))

    assert {function for _line, function in _log_deletes(tree)} == {"_keep_under_next_number"}
