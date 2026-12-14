"""
Every log record of the application can reach processing.log.

``core.logging.configure_logging`` puts the handlers of the application log
on the logger ``surfsifter``. A logger outside that namespace has no handler:
its warnings and errors reach only the console, through Python's handler of
last resort, and its other records are lost; in a build without a console
all of them are lost (#152). So every module gets its logger from
``core.logging.get_logger``, and the scan at the end fails on any other way
to get a logger: ``logging.getLogger`` in every form, and the functions of
the ``logging`` module that write through the root logger.

What the scan cannot see: a logger reached in a roundabout way
(``getattr(logging, "getLogger")``, ``logging.Logger.manager``), and a
logger handed in from outside as an argument.
"""
from __future__ import annotations

import ast
import logging
import re
from collections import Counter
from pathlib import Path

import pytest

from core.logging import LOG_FILE_NAME, configure_logging

SRC = Path(__file__).resolve().parents[2] / "src"

# Where a logger is made without get_logger on purpose: file and function,
# one call each, with the reason
EXCEPTIONS = {
    ("core/logging.py", "configure_logging"): (
        "the logger 'surfsifter' itself, which gets the handlers of processing.log and the console"
    ),
    ("core/logging.py", "get_logger"): (
        "the logger 'surfsifter' itself, whose children all loggers of the application are"
    ),
    ("core/audit_logging.py", "CaseLogger._setup_logger"): (
        "the case audit log: a logger of its own per case with its own file handler and "
        "propagate=False, so its records go to case_audit.log and not into processing.log"
    ),
    ("core/audit_logging.py", "EvidenceLogger._setup_logger"): (
        "an evidence log: a logger of its own per evidence with its own file handler and "
        "propagate=False, so its records go to logs/evidence_<id>.log and not into processing.log"
    ),
}

# The functions of the logging module that write a record through the root
# logger (warn and fatal call warning and critical)
ROOT_FUNCTIONS = {"debug", "info", "warning", "warn", "error", "exception", "critical", "fatal", "log"}

# The classes of the logging module that make a logger outside the namespace
LOGGER_CLASSES = {"Logger", "RootLogger"}


# --- processing.log ---------------------------------------------------------

@pytest.fixture
def application_log(tmp_path: Path):
    """configure_logging() as the application calls it; the "surfsifter" logger is restored afterwards."""
    base = logging.getLogger("surfsifter")
    saved = (list(base.handlers), base.level, base.propagate)
    last_resort = logging.lastResort.formatter
    log_dir = tmp_path / "logs"
    configure_logging(log_dir)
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
    return log_file.read_text(encoding="utf-8").splitlines()


def test_the_records_of_a_module_logger_are_in_processing_log(application_log):
    """An error, a warning and an info line of a module of the application, each on one line of the file."""
    from app.data import _file_list

    _file_list.logger.error("File list query failed: %s", "a\nb")
    _file_list.logger.warning("File list has no rows for evidence %d", 3)
    _file_list.logger.info("File list loaded: %d rows", 12)

    lines = _records(application_log)
    for level, message in (
        ("ERROR", r"File list query failed: a\\nb"),
        ("WARNING", "File list has no rows for evidence 3"),
        ("INFO", "File list loaded: 12 rows"),
    ):
        pattern = rf"\d{{4}}-\d\d-\d\dT\d\d:\d\d:\d\dZ {level} surfsifter\.app\.data\._file_list {message}"
        assert [line for line in lines if re.fullmatch(pattern, line)], (level, lines)


# --- the scan ---------------------------------------------------------------

class _Finder(ast.NodeVisitor):
    """Every place that gets a logger without get_logger, as (function, text)."""

    def __init__(self) -> None:
        self.found: list[tuple[str, str]] = []
        self._scope: list[str] = []
        self._aliases = {"logging"}  # names the logging module is imported as
        self._classes: set[str] = set()  # names Logger and RootLogger are imported as

    def _add(self, node: ast.AST, text: str) -> None:
        self.found.append((".".join(self._scope) or "<module>", f"{node.lineno}: {text}"))

    def _scoped(self, node) -> None:
        self._scope.append(node.name)
        self.generic_visit(node)
        self._scope.pop()

    visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = _scoped

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            if alias.name == "logging" and alias.asname:
                self._aliases.add(alias.asname)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        if node.module == "logging" and not node.level:
            for alias in node.names:
                if alias.name in {"getLogger", "root"} | ROOT_FUNCTIONS:
                    self._add(node, f"from logging import {alias.name}")
                elif alias.name in LOGGER_CLASSES:
                    # Allowed as a type in a hint; a call is found in visit_Call
                    self._classes.add(alias.asname or alias.name)

    def visit_Name(self, node: ast.Name) -> None:
        if node.id == "getLogger":
            self._add(node, "getLogger")

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr == "getLogger":
            self._add(node, "getLogger")
        elif isinstance(node.value, ast.Name) and node.value.id in self._aliases:
            if node.attr == "root":
                self._add(node, "logging.root")
            elif node.attr in ROOT_FUNCTIONS:
                self._add(node, f"logging.{node.attr}")
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        # A logger made by hand (as a type in a hint, logging.Logger is fine)
        func = node.func
        if (
            isinstance(func, ast.Attribute) and func.attr in LOGGER_CLASSES
            and isinstance(func.value, ast.Name) and func.value.id in self._aliases
        ):
            self._add(node, f"logging.{func.attr}(...)")
        elif isinstance(func, ast.Name) and func.id in self._classes:
            self._add(node, f"{func.id}(...)")
        self.generic_visit(node)


def _loggers_made(source: str) -> list[tuple[str, str]]:
    finder = _Finder()
    finder.visit(ast.parse(source))
    return finder.found


def _not_allowed(rel: str, source: str) -> list[str]:
    found = []
    allowed = Counter(function for (path, function) in EXCEPTIONS if path == rel)
    for function, text in _loggers_made(source):
        if allowed[function]:
            allowed[function] -= 1
        else:
            found.append(f"{rel}:{text} (in {function})")
    return found


def test_every_logger_of_the_application_is_got_from_get_logger():
    """No module of ``src`` gets a logger outside the namespace of processing.log, apart from the exceptions above."""
    found = []
    for path in sorted(SRC.rglob("*.py")):
        rel = path.relative_to(SRC).as_posix()
        found += _not_allowed(rel, path.read_text(encoding="utf-8"))

    assert found == []


def test_every_exception_is_still_in_the_source():
    """The scan sees the calls the exceptions are for, so it is not empty by mistake and no exception is left over."""
    seen = Counter()
    for rel in {path for path, _ in EXCEPTIONS}:
        for function, text in _loggers_made((SRC / rel).read_text(encoding="utf-8")):
            assert "getLogger" in text
            seen[(rel, function)] += 1

    assert seen == Counter(EXCEPTIONS.keys())


@pytest.mark.parametrize(
    "source",
    [
        "import logging\nlogger = logging.getLogger(__name__)\n",
        "import logging\nLOGGER = logging.getLogger('app.features.x')\n",
        "import logging\nlogging.getLogger().setLevel(logging.DEBUG)\n",
        "from logging import getLogger\nlogger = getLogger(__name__)\n",
        "from logging import getLogger as make\nlogger = make(__name__)\n",
        "import logging as log\nlogger = log.getLogger(__name__)\n",
        "import logging\nfactory = logging.getLogger\n",
        "import logging\ndef f():\n    logging.getLogger(__name__).warning('x')\n",
        "import logging\nclass A:\n    log = logging.getLogger('a')\n",
        "import logging\nclass A:\n    def run(self):\n        import logging\n        logging.getLogger(__name__).info('x')\n",
        "import logging\nlogging.warning('x')\n",
        "import logging as log\nlog.info('x')\n",
        "from logging import error\nerror('x')\n",
        "import logging\nlogging.root.error('x')\n",
        "import logging\nlogger = logging.Logger('x')\n",
        "import logging\nlogging.fatal('x')\n",
        "from logging import fatal\nfatal('x')\n",
        "from logging import Logger\nlogger = Logger('x')\n",
        "from logging import Logger as Made\nlogger = Made('x')\n",
        "from logging import RootLogger\nlogger = RootLogger(10)\n",
        "import logging\nlogger = logging.RootLogger(10)\n",
    ],
)
def test_the_scan_finds_a_logger_that_is_not_got_from_get_logger(source):
    assert _not_allowed("app/features/x/tab.py", source) != []


def test_the_scan_leaves_get_logger_and_the_rest_of_the_logging_module_alone():
    source = (
        "import logging\n"
        "from logging import Logger\n"
        "from core.logging import get_logger\n"
        "logger = get_logger(__name__)\n"
        "def f(log: logging.Logger, level: int = logging.INFO) -> Logger:\n"
        "    logger.log(level, 'x')\n"
        "    return logging.LoggerAdapter(log, {})\n"
    )

    assert _not_allowed("app/features/x/tab.py", source) == []


def test_an_exception_holds_for_its_own_function_only():
    source = "import logging\ndef configure_logging():\n    logging.getLogger('surfsifter')\n"

    assert _not_allowed("core/logging.py", source) == []
    assert _not_allowed("core/other.py", source) != []
    assert _not_allowed("core/logging.py", source + "def other():\n    logging.getLogger('x')\n") != []
