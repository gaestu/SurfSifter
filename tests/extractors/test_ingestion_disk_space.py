"""Disk space of an ingestion (issue #181).

The ingestion frame (``extractors._shared.ingestion_frame``) with
``core.database.helpers.ingestion_space``:

- after the transaction has ended (commit or rollback) a truncating
  checkpoint gives the space of the ``-wal`` file back; a reader that holds
  it up or a checkpoint that fails is a line of the log and changes nothing
  in the result, and the busy timeout of the connection is put back;
- before the transaction begins, the free space on the disk of the
  evidence database is compared with 1.5 x the bytes of the rows the
  ingestion replaces + a reserve of 256 MiB; an ingestion that needs more
  does not start and leaves the database as it was;
- the size of the replaced rows (``dbstat``) is only read when the free
  space is less than the database could need;
- a check that could not be made has a value of its own in the log.

The free space is set with a stand-in for ``shutil.disk_usage``; the
databases are real files (WAL) made by the migrations.
"""
from __future__ import annotations

import logging
import math
import os
import sqlite3
import time
from collections import namedtuple
from pathlib import Path
from typing import Any, Callable, List, Optional

import pytest

from core.database.connection import migrate
from core.database.helpers import ingestion_space
from core.database.manager import EVIDENCE_MIGRATIONS_DIR
from core.database.helpers.ingestion_space import RESERVE_BYTES, format_size
from extractors.base import BaseExtractor, ExtractorMetadata

NAME = "disk_space_test_extractor"
OTHER = "firefox_history"
EVIDENCE = 1

# The -wal file after an ingestion is not larger than this (it is emptied by
# the checkpoint; without it, it holds the pages of the rows written)
WAL_LIMIT = 64 * 1024
# Rows of the large ingestion: enough for a -wal file of several MB
MANY_ROWS = 20_000

CUT_BACK_LINE = "Journal file (-wal) of the evidence database cut back after the ingestion"
BUSY_LINE = (
    "Journal file (-wal) of the evidence database not cut back after the ingestion: another "
    "connection was reading or writing the database at that moment. The file keeps its size "
    "until a later ingestion of this evidence empties it or the last connection to the "
    "database is closed"
)
# Far above the bound of the reader test (5 s): a checkpoint that waited would show
READER_TEST_BUSY_TIMEOUT_MS = 30_000

Usage = namedtuple("Usage", "total used free")


class Callbacks:
    def __init__(self) -> None:
        self.errors: List[str] = []
        self.logs: List[tuple] = []

    def on_progress(self, *args, **kwargs):
        pass

    def on_step(self, *args, **kwargs):
        pass

    def on_log(self, message, level="info"):
        self.logs.append((level, message))

    def on_error(self, error, details=""):
        self.errors.append(f"{error}: {details}" if details else error)

    def is_cancelled(self) -> bool:
        return False

    def messages(self, level: Optional[str] = None) -> List[str]:
        return [message for entry_level, message in self.logs if level in (None, entry_level)]


class SpaceTestExtractor(BaseExtractor):
    """An extractor whose ingestion is the function given to it."""

    ingestion_tables = ("urls",)

    def __init__(self, body: Callable[..., Any]) -> None:
        self.body = body

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name=NAME, display_name="Disk Space Test", description="", category="browser",
            requires_tools=[], can_extract=True, can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs):
        return True, ""

    def can_run_ingestion(self, output_dir):
        return True, ""

    def get_config_widget(self, parent):
        return None

    def get_output_dir(self, case_root, evidence_label, config=None):
        return Path(case_root)

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
        return self.body(evidence_conn, callbacks)


def ingest(conn, body) -> tuple:
    callbacks = Callbacks()
    result = SpaceTestExtractor(body).run_ingestion(Path("."), conn, EVIDENCE, {}, callbacks)
    return result, callbacks


def add_urls(conn, count: int, discovered_by: str = NAME, prefix: str = "new") -> None:
    conn.executemany(
        "INSERT INTO urls (evidence_id, url, domain, discovered_by, run_id, source_path) VALUES (?, ?, ?, ?, ?, ?)",
        [
            (EVIDENCE, f"https://{prefix}-{i % 97}.example/path/{i}/index.html?q={i * 7919}",
             f"{prefix}-{i % 97}.example", discovered_by, "run-1", f"/Users/x/History:{i}")
            for i in range(count)
        ],
    )


def writes(count: int, fail: bool = False) -> Callable[..., Any]:
    def body(conn, callbacks):
        add_urls(conn, count)
        conn.commit()
        if fail:
            raise sqlite3.OperationalError("disk I/O error")
        return {"urls": count}
    return body


def journal_lines(callbacks) -> List[tuple]:
    """The lines of the run log about the -wal file."""
    return [entry for entry in callbacks.logs if "Journal file" in entry[1]]


def app_log(caplog) -> List[str]:
    """The lines of the application log about the free space, the -wal file and the busy timeout."""
    return [
        record.getMessage() for record in caplog.records
        if any(key in record.getMessage() for key in ("Free space", "Journal file", "busy timeout"))
    ]


def db_path(conn) -> str:
    return conn.execute("PRAGMA database_list").fetchone()[2]


def wal_size(conn) -> int:
    try:
        return os.stat(db_path(conn) + "-wal").st_size
    except FileNotFoundError:
        return 0


def dump(conn) -> dict:
    """Every row of every table (the content, not only the counts)."""
    tables = [
        row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND sql NOT LIKE 'CREATE VIRTUAL%' ORDER BY name"
        )
    ]
    return {
        table: sorted((tuple(row) for row in conn.execute(f'SELECT * FROM "{table}"')), key=repr)
        for table in tables
    }


@pytest.fixture
def conn(evidence_db):
    """An evidence database with earlier rows of the extractor and rows of another."""
    add_urls(evidence_db, 300, prefix="earlier")
    add_urls(evidence_db, 200, discovered_by=OTHER, prefix="other")
    evidence_db.commit()
    return evidence_db


@pytest.fixture
def free_space(monkeypatch):
    """Set what ``shutil.disk_usage`` says is free on the disk of the evidence database."""
    def set_free(free: int) -> None:
        monkeypatch.setattr(
            ingestion_space.shutil, "disk_usage", lambda path: Usage(10**15, 0, free)
        )
    return set_free


def deny(conn, action: int, name: str) -> None:
    """Make SQLite refuse one thing on ``conn`` (a pragma or reading a table)."""
    def authorizer(code, arg1, arg2, dbname, source):
        if code == action and arg1 == name:
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK
    conn.set_authorizer(authorizer)


def statements(conn) -> List[str]:
    seen: List[str] = []
    conn.set_trace_callback(seen.append)
    return seen


def database_bytes(conn) -> int:
    return conn.execute("PRAGMA page_count").fetchone()[0] * conn.execute("PRAGMA page_size").fetchone()[0]


# ------------------------------------------------- the -wal file is cut back
def test_the_wal_file_is_cut_back_after_an_ingestion_that_wrote_many_rows(conn, caplog):
    with caplog.at_level(logging.INFO, logger="surfsifter"):
        result, callbacks = ingest(conn, writes(MANY_ROWS))

    assert result.status == "success" and result.records == MANY_ROWS
    assert wal_size(conn) <= WAL_LIMIT
    # Said in the application log only: every ingestion would write it into the run log
    assert journal_lines(callbacks) == []
    assert app_log(caplog) == [f"Ingestion of {NAME} (evidence {EVIDENCE}): {CUT_BACK_LINE}"]


def test_the_wal_file_is_cut_back_after_an_ingestion_that_was_rolled_back(conn):
    """A small page cache lets the transaction spill into the -wal file before the
    rollback, as a large ingestion does with the cache of the application."""
    conn.execute("PRAGMA cache_size = 50")
    before = dump(conn)

    result, callbacks = ingest(conn, writes(MANY_ROWS, fail=True))

    assert result.status == "error"
    assert dump(conn) == before
    assert wal_size(conn) <= WAL_LIMIT
    assert journal_lines(callbacks) == []


def test_the_wal_file_is_cut_back_after_a_commit_that_failed(conn, monkeypatch):
    from core.database.helpers.transactions import IngestionTransaction

    def failing_commit(self):
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(IngestionTransaction, "commit", failing_commit)
    before = dump(conn)

    result, callbacks = ingest(conn, writes(MANY_ROWS))

    assert result.status == "error" and "database or disk is full" in result.error
    assert dump(conn) == before
    assert wal_size(conn) <= WAL_LIMIT
    assert journal_lines(callbacks) == []


def test_cut_back_wal_says_cut_back_and_puts_the_busy_timeout_back(conn):
    conn.execute("PRAGMA busy_timeout = 1234")
    add_urls(conn, 2000)
    conn.commit()

    outcome = ingestion_space.cut_back_wal(conn)

    assert (outcome.outcome, outcome.detail, outcome.restore_error) == ("cut_back", "", "")
    assert outcome.message() == CUT_BACK_LINE
    assert wal_size(conn) <= WAL_LIMIT
    assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 1234


def test_a_reader_keeps_the_wal_file_and_the_ingestion_still_succeeds(conn, caplog):
    """The busy timeout is far above the bound of the time: a checkpoint that waited for
    the reader would take 30 seconds."""
    conn.execute(f"PRAGMA busy_timeout = {READER_TEST_BUSY_TIMEOUT_MS}")
    reader = sqlite3.connect(db_path(conn))
    try:
        reader.execute("BEGIN")
        reader.execute("SELECT COUNT(*) FROM urls").fetchone()

        started = time.monotonic()
        with caplog.at_level(logging.INFO, logger="surfsifter"):
            result, callbacks = ingest(conn, writes(MANY_ROWS))
        took = time.monotonic() - started

        assert result.status == "success" and result.records == MANY_ROWS
        assert result.error == "" and callbacks.errors == []
        assert took < 5, f"the ingestion waited for the reader ({took:.1f} s)"
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == READER_TEST_BUSY_TIMEOUT_MS
        assert journal_lines(callbacks) == [("info", BUSY_LINE)]
        assert app_log(caplog) == [f"Ingestion of {NAME} (evidence {EVIDENCE}): {BUSY_LINE}"]
        assert wal_size(conn) > WAL_LIMIT  # the reader holds it: not given back
    finally:
        reader.rollback()
        reader.close()


def test_the_busy_timeout_is_put_back_after_the_checkpoint(conn):
    conn.execute("PRAGMA busy_timeout = 1234")

    ingest(conn, writes(10))

    assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 1234


# ------------------------------------- a check or a checkpoint that could not be made
def outcome_of(case_factory, caplog, change=None) -> dict:
    """One ingestion on a fresh case with earlier rows; ``change(evidence, monkeypatch)``
    makes one thing fail for this ingestion only."""
    ctx = case_factory()
    evidence = ctx.manager.get_evidence_conn(ctx.evidence_id, ctx.evidence_label)
    add_urls(evidence, 300, prefix="earlier")
    evidence.commit()
    caplog.clear()
    with pytest.MonkeyPatch.context() as patch, caplog.at_level(logging.DEBUG, logger="surfsifter"):
        if change is not None:
            change(evidence, patch)
        result, callbacks = ingest(evidence, writes(MANY_ROWS))
    evidence.set_authorizer(None)
    seen = {
        "result": (
            result.status, result.records, result.written, result.replaced, result.missing,
            result.error, result.tags_carried, result.tags_lost, result.counts, callbacks.errors,
        ),
        "rows": [tuple(row) for row in evidence.execute("SELECT url, discovered_by FROM urls ORDER BY id")],
        "logs": list(callbacks.logs),
        "app_log": app_log(caplog),
        "wal": wal_size(evidence),
        "busy_timeout": evidence.execute("PRAGMA busy_timeout").fetchone()[0],
    }
    ctx.manager.close_all()
    ctx.case_conn.close()
    return seen


def deny_pragma(name: str, value=None) -> Callable[..., None]:
    """Refuse ``PRAGMA name`` (the read with ``value=None``, else the set to that value)."""
    def change(evidence, patch):
        def authorizer(code, arg1, arg2, dbname, source):
            if code == sqlite3.SQLITE_PRAGMA and arg1 == name and arg2 == value:
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        evidence.set_authorizer(authorizer)
    return change


def raises_in_count(evidence, patch):
    from core.database.helpers.ingestion_rows import ExtractorRows

    def count(self):
        raise RuntimeError("the count broke")

    patch.setattr(ExtractorRows, "count_earlier", count)
    # less free than the whole database could need, so the rows are counted
    patch.setattr(ingestion_space.shutil, "disk_usage", lambda path: Usage(10**15, 0, RESERVE_BYTES))


def refuses_table_info_before_the_begin(evidence, patch):
    """``PRAGMA table_info`` fails outside a transaction only: in the check, not in the frame."""
    def authorizer(code, arg1, arg2, dbname, source):
        if code == sqlite3.SQLITE_PRAGMA and arg1 == "table_info" and not evidence.in_transaction:
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK
    evidence.set_authorizer(authorizer)


def raises_in_cut_back(evidence, patch):
    import extractors._shared.ingestion_frame as frame

    def cut_back(conn):
        raise RuntimeError("the checkpoint broke")

    patch.setattr(frame, "cut_back_wal", cut_back)


NOT_RUN = "Journal file (-wal) of the evidence database not cut back after the ingestion: the checkpoint was not run: "


@pytest.mark.parametrize("change, level, line, cut_back", [
    pytest.param(
        deny_pragma("database_list"), "warning",
        "Free space before the ingestion not checked: the path of the evidence database could not be read "
        "(not authorized)",
        True, id="path of the database not readable",
    ),
    pytest.param(
        raises_in_count, "warning",
        "Free space before the ingestion not checked: the check failed (RuntimeError: the count broke)",
        True, id="check raises another exception",
    ),
    pytest.param(
        deny_pragma("busy_timeout"), "warning",
        NOT_RUN + "the busy timeout of the connection could not be read (not authorized)",
        False, id="busy timeout not readable",
    ),
    pytest.param(
        deny_pragma("busy_timeout", "0"), "warning",
        NOT_RUN + "the busy timeout of the connection could not be set to 0 (not authorized)",
        False, id="busy timeout cannot be set to 0",
    ),
    pytest.param(
        raises_in_cut_back, "warning",
        "Journal file (-wal) of the evidence database not cut back after the ingestion: the checkpoint "
        "failed (RuntimeError: the checkpoint broke)",
        False, id="checkpoint raises another exception",
    ),
    pytest.param(
        deny_pragma("wal_checkpoint", "TRUNCATE"), "warning",
        "Journal file (-wal) of the evidence database not cut back after the ingestion: the checkpoint "
        "failed (not authorized)",
        False, id="checkpoint fails",
    ),
    pytest.param(
        refuses_table_info_before_the_begin, "warning",
        "Free space before the ingestion not checked: the tables of the rows it replaces could not be read "
        "(not authorized)",
        True, id="tables of the rows replaced not readable",
    ),
])
def test_a_check_or_checkpoint_that_could_not_be_made_has_a_value_of_its_own(
    case_factory, caplog, change, level, line, cut_back
):
    normal = outcome_of(case_factory, caplog)
    changed = outcome_of(case_factory, caplog, change)

    # The ingestion goes on with the result it would have had
    assert normal["result"][0] == "success"
    assert changed["result"] == normal["result"]
    assert changed["rows"] == normal["rows"]
    # The run log has this value and no other line more
    assert [entry for entry in changed["logs"] if entry not in normal["logs"]] == [(level, line)]
    assert [entry for entry in normal["logs"] if entry not in changed["logs"]] == []
    # The application log names it, and "cut back" only where the file was cut back
    assert f"Ingestion of {NAME} (evidence {EVIDENCE}): {line}" in changed["app_log"]
    cut_back_logged = f"Ingestion of {NAME} (evidence {EVIDENCE}): {CUT_BACK_LINE}" in changed["app_log"]
    assert cut_back_logged is cut_back
    assert (changed["wal"] <= WAL_LIMIT) is cut_back
    assert not [text for text in changed["app_log"] + [m for _, m in changed["logs"]] if "enough" in text]
    assert changed["busy_timeout"] == normal["busy_timeout"]


def test_a_busy_timeout_that_cannot_be_put_back_is_said(case_factory, caplog):
    """The file is cut back, but the connection keeps a busy timeout of 0: the run log says so."""
    normal = outcome_of(case_factory, caplog)
    before = normal["busy_timeout"]
    changed = outcome_of(case_factory, caplog, deny_pragma("busy_timeout", str(before)))

    line = (
        f"The busy timeout of the connection to the evidence database could not be put back to {before} ms "
        "after the checkpoint (not authorized): a write through this connection that meets a lock then fails "
        "at once instead of waiting"
    )
    assert changed["result"] == normal["result"]
    assert [entry for entry in changed["logs"] if entry not in normal["logs"]] == [("warning", line)]
    assert f"Ingestion of {NAME} (evidence {EVIDENCE}): {CUT_BACK_LINE}" in changed["app_log"]
    assert changed["wal"] <= WAL_LIMIT
    assert changed["busy_timeout"] == 0


def test_a_declaration_that_breaks_the_check_ends_as_the_frame_ends_it(evidence_db):
    """``ingestion_not_compared`` of a wrong form raises a TypeError in ``ExtractorRows``: the
    check is "not checked", and the frame meets the error again after the begin and ends
    ``error`` (it never raises for an error of an ingestion)."""
    class WrongForm(SpaceTestExtractor):
        ingestion_not_compared = {"urls": 5}

    add_urls(evidence_db, 30, prefix="earlier")
    evidence_db.commit()
    before = dump(evidence_db)
    callbacks = Callbacks()

    result = WrongForm(writes(10)).run_ingestion(Path("."), evidence_db, EVIDENCE, {}, callbacks)

    assert result.status == "error" and result.error.startswith("TypeError: ")
    assert dump(evidence_db) == before
    assert [m for m in callbacks.messages() if m.startswith("Free space")] == [
        "Free space before the ingestion not checked: the tables of the rows it replaces could not be read "
        "(TypeError: 'int' object is not iterable)"
    ]


class FailingConnection:
    """A real connection whose statements that contain a key raise the error given for it."""

    def __init__(self, conn, failures: dict) -> None:
        self.conn = conn
        self.failures = failures

    def execute(self, sql, *args):
        for key, error in self.failures.items():
            if sql == key:
                raise error
        return self.conn.execute(sql, *args)


@pytest.mark.parametrize("failures, outcome, detail, restore_error, timeout_after", [
    pytest.param(
        {"PRAGMA wal_checkpoint(TRUNCATE)": RuntimeError("broke")},
        "failed", "the checkpoint failed (RuntimeError: broke)", "", 1234,
        id="checkpoint raises another exception, busy timeout put back",
    ),
    pytest.param(
        {"PRAGMA wal_checkpoint(TRUNCATE)": RuntimeError("broke"),
         "PRAGMA busy_timeout = 1234": sqlite3.OperationalError("database is locked")},
        "failed", "the checkpoint failed (RuntimeError: broke)", "database is locked", 0,
        id="checkpoint raises another exception, busy timeout not put back",
    ),
    pytest.param(
        {"PRAGMA busy_timeout = 1234": TypeError("odd")},
        "cut_back", "", "TypeError: odd", 0,
        id="cut back, busy timeout not put back (another exception)",
    ),
    pytest.param(
        {"PRAGMA busy_timeout": TypeError("odd")},
        "failed", "the checkpoint was not run: the busy timeout of the connection could not be read "
        "(TypeError: odd)", "", 1234,
        id="busy timeout not readable (another exception)",
    ),
    pytest.param(
        {"PRAGMA busy_timeout = 0": RuntimeError("odd")},
        "failed", "the checkpoint was not run: the busy timeout of the connection could not be set to 0 "
        "(RuntimeError: odd)", "", 1234,
        id="busy timeout cannot be set to 0 (another exception)",
    ),
])
def test_cut_back_wal_gives_an_outcome_for_every_error(conn, failures, outcome, detail, restore_error,
                                                       timeout_after):
    conn.execute("PRAGMA busy_timeout = 1234")
    add_urls(conn, 2000)
    conn.commit()

    result = ingestion_space.cut_back_wal(FailingConnection(conn, failures))  # raises nothing

    assert (result.outcome, result.detail, result.restore_error) == (outcome, detail, restore_error)
    assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == timeout_after
    if outcome == "failed":
        assert result.message() == (
            f"Journal file (-wal) of the evidence database not cut back after the ingestion: {detail}"
        )
        assert wal_size(conn) > WAL_LIMIT
    else:
        assert wal_size(conn) <= WAL_LIMIT
    if restore_error:
        assert result.restore_message() == (
            "The busy timeout of the connection to the evidence database could not be put back to 1234 ms "
            f"after the checkpoint ({restore_error}): a write through this connection that meets a lock "
            "then fails at once instead of waiting"
        )
    else:
        assert result.restore_message() == ""


@pytest.mark.parametrize("statement", [
    pytest.param("PRAGMA wal_checkpoint(TRUNCATE)", id="on the checkpoint"),
    pytest.param("PRAGMA busy_timeout = 0", id="on the set to 0"),
])
def test_cut_back_wal_puts_the_busy_timeout_back_when_a_base_exception_leaves_it(conn, statement):
    conn.execute("PRAGMA busy_timeout = 7000")
    add_urls(conn, 2000)
    conn.commit()

    class Interrupted(BaseException):
        pass

    with pytest.raises(Interrupted):
        ingestion_space.cut_back_wal(FailingConnection(conn, {statement: Interrupted()}))

    assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 7000
    assert wal_size(conn) > WAL_LIMIT


# -------------------------------- a large -wal file is cut back before a refusal
BEFORE_REFUSAL_CUT_BACK = (
    f"Ingestion of {NAME} (evidence {EVIDENCE}): Journal file (-wal) of the evidence database cut back "
    "when the free space was too little for the ingestion"
)
BEFORE_REFUSAL_BUSY = (
    "Journal file (-wal) of the evidence database not cut back when the free space was too little for the "
    "ingestion: another connection was reading or writing the database at that moment. The file keeps its "
    "size until a later ingestion of this evidence empties it or the last connection to the database is closed"
)


def leave_a_large_wal(conn):
    """An ingestion with a reader open: its -wal file is not cut back. Returns the reader."""
    reader = sqlite3.connect(db_path(conn))
    reader.execute("BEGIN")
    reader.execute("SELECT COUNT(*) FROM urls").fetchone()
    result, _ = ingest(conn, writes(MANY_ROWS))
    assert result.status == "success" and wal_size(conn) > 1024 * 1024
    return reader


def needed_now(conn, monkeypatch) -> int:
    """What the check would say is needed for the next ingestion."""
    from core.database.helpers.ingestion_rows import ExtractorRows

    with monkeypatch.context() as patch:
        patch.setattr(ingestion_space.shutil, "disk_usage", lambda path: Usage(10**15, 0, 0))
        check = ingestion_space.check_space(conn, ExtractorRows(conn, EVIDENCE, NAME, ("urls",)).count_earlier)
    return check.needed


def free_grows_with_the_emptied_wal(conn, monkeypatch, base: int) -> None:
    """The free space is ``base`` less the real size of the -wal file: emptying it frees its space."""
    monkeypatch.setattr(
        ingestion_space.shutil, "disk_usage", lambda path: Usage(10**15, 0, base - wal_size(conn))
    )


def test_a_refusal_becomes_a_start_when_the_wal_file_is_cut_back(conn, monkeypatch, caplog):
    reader = leave_a_large_wal(conn)
    reader.rollback()
    reader.close()
    needed = needed_now(conn, monkeypatch)
    free_grows_with_the_emptied_wal(conn, monkeypatch, needed - 1 + wal_size(conn))

    with caplog.at_level(logging.INFO, logger="surfsifter"):
        result, callbacks = ingest(conn, writes(10))

    assert result.status == "success" and result.records == 10
    assert BEFORE_REFUSAL_CUT_BACK in app_log(caplog)
    assert [m for m in callbacks.messages() if "Journal file" in m or m.startswith("Free space")] == []
    assert callbacks.errors == []


def test_a_refusal_stays_when_the_wal_file_cannot_be_cut_back(conn, monkeypatch):
    reader = leave_a_large_wal(conn)
    try:
        needed = needed_now(conn, monkeypatch)
        free_grows_with_the_emptied_wal(conn, monkeypatch, needed - 1 + wal_size(conn))
        before = dump(conn)

        result, callbacks = ingest(conn, writes(10))

        assert result.status == "error"
        assert result.error.endswith(f"Free: {format_size(needed - 1)}")
        assert f"Needed (an estimate): {format_size(needed)}, " in result.error
        assert ("info", BEFORE_REFUSAL_BUSY) in callbacks.logs
        assert dump(conn) == before
    finally:
        reader.rollback()
        reader.close()


def test_a_refusal_stays_when_the_space_is_still_too_little_and_gives_the_last_numbers(
    conn, monkeypatch, caplog
):
    reader = leave_a_large_wal(conn)
    reader.rollback()
    reader.close()
    needed = needed_now(conn, monkeypatch)
    large = wal_size(conn)
    free_grows_with_the_emptied_wal(conn, monkeypatch, needed - 1)
    before = dump(conn)

    with caplog.at_level(logging.INFO, logger="surfsifter"):
        result, callbacks = ingest(conn, writes(10))

    assert result.status == "error"
    # The numbers of the second comparison, after the file was emptied
    assert result.error.endswith(f"Free: {format_size(needed - 1)}")
    assert format_size(needed - 1 - large) not in result.error
    assert BEFORE_REFUSAL_CUT_BACK in app_log(caplog)
    assert [m for m in callbacks.messages() if "Journal file" in m] == []
    assert dump(conn) == before


# ------------------------------------------------ the check before it starts
def test_an_ingestion_that_needs_more_than_is_free_does_not_start(conn, free_space):
    free_space(RESERVE_BYTES)
    before = dump(conn)
    called = []

    result, callbacks = ingest(conn, lambda c, cb: called.append(True) or {"urls": 0})

    assert called == []
    assert result.status == "error" and not result.ok
    assert result.error.startswith(
        "The ingestion did not start: not enough free space on the disk of the evidence database. "
        "Needed (an estimate): "
    )
    assert f"Free: {format_size(RESERVE_BYTES)}" in result.error
    assert "for the earlier rows of this extractor that the ingestion replaces, plus a reserve of " \
           f"{format_size(RESERVE_BYTES)}" in result.error
    assert callbacks.errors == [f"Ingestion did not start: {result.error}"]
    assert dump(conn) == before


def test_a_first_ingestion_is_compared_with_the_reserve_alone(evidence_db, free_space):
    free_space(RESERVE_BYTES - 1)
    before = dump(evidence_db)

    result, callbacks = ingest(evidence_db, writes(10))

    assert result.status == "error"
    assert result.error == (
        "The ingestion did not start: not enough free space on the disk of the evidence database. "
        f"Needed (an estimate): {format_size(RESERVE_BYTES)}, made of a reserve of "
        f"{format_size(RESERVE_BYTES)}; the ingestion replaces no earlier rows. "
        f"Free: {format_size(RESERVE_BYTES - 1)}"
    )
    assert dump(evidence_db) == before


def test_a_first_ingestion_with_the_reserve_free_starts(evidence_db, free_space):
    free_space(RESERVE_BYTES)

    result, _ = ingest(evidence_db, writes(10))

    assert result.status == "success" and result.records == 10


def test_the_rows_replaced_are_not_read_when_the_database_would_fit(conn, free_space):
    free_space(math.ceil(1.5 * database_bytes(conn)) + RESERVE_BYTES)
    seen = statements(conn)

    result, _ = ingest(conn, writes(10))
    conn.set_trace_callback(None)

    assert result.status == "success"
    assert not [sql for sql in seen if "dbstat" in sql]


def test_the_rows_replaced_are_read_when_the_free_space_is_less(conn, free_space):
    free_space(math.ceil(1.5 * database_bytes(conn)) + RESERVE_BYTES - 1)
    seen = statements(conn)

    result, _ = ingest(conn, writes(10))
    conn.set_trace_callback(None)

    assert result.status == "success"  # the earlier rows are far smaller than the database
    assert [sql for sql in seen if "dbstat" in sql]


def test_the_size_of_the_replaced_rows_is_their_share_of_a_table_of_two_extractors(conn, free_space):
    """300 rows of the extractor and 200 of another in urls: the estimate counts 300/500 of the
    pages of the table and its indexes."""
    names = ["urls"] + [
        row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'urls'")
    ]
    pages = sum(
        conn.execute("SELECT SUM(pgsize) FROM dbstat WHERE name = ? AND aggregate = TRUE", (name,)).fetchone()[0]
        or 0
        for name in names
    )
    replaced = math.ceil(pages * 300 / 500)
    needed = math.ceil(1.5 * replaced) + RESERVE_BYTES
    free_space(needed - 1)

    result, _ = ingest(conn, writes(10))

    assert result.status == "error"
    assert f"Needed (an estimate): {format_size(needed)}, made of 1.5 x {format_size(replaced)} for the " \
           "earlier rows of this extractor that the ingestion replaces" in result.error

    free_space(needed)
    result, _ = ingest(conn, writes(10))
    assert result.status == "success"


# ------------------------------------------------------ values of their own
def test_free_space_that_cannot_be_read_is_not_checked(conn, monkeypatch):
    def unreadable(path):
        raise OSError("Input/output error")

    monkeypatch.setattr(ingestion_space.shutil, "disk_usage", unreadable)

    result, callbacks = ingest(conn, writes(10))

    assert result.status == "success"
    assert callbacks.messages("warning") == [
        "Free space before the ingestion not checked: the free space on the disk of the evidence "
        "database could not be read (Input/output error)"
    ]


def test_a_database_without_a_file_is_not_checked(caplog, monkeypatch):
    def must_not_be_asked(path):
        raise AssertionError("disk_usage asked for a database without a file")

    monkeypatch.setattr(ingestion_space.shutil, "disk_usage", must_not_be_asked)
    memory = sqlite3.connect(":memory:")
    migrate(memory, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    with caplog.at_level(logging.INFO, logger="surfsifter"):
        result, callbacks = ingest(memory, writes(10))

    assert result.status == "success" and result.records == 10
    assert [
        record.getMessage() for record in caplog.records if "not checked" in record.getMessage()
    ] == [
        f"Free space before the ingestion of {NAME} (evidence {EVIDENCE}) not checked: the evidence database "
        "has no file name (a database in memory or a temporary one)"
    ]
    # No -wal file: no line about one
    assert not [message for message in callbacks.messages() if "Journal file" in message]
    memory.close()


def test_without_dbstat_the_reserve_alone_is_compared_and_the_log_says_why(conn, free_space):
    free_space(RESERVE_BYTES)
    deny(conn, sqlite3.SQLITE_READ, "dbstat")

    result, callbacks = ingest(conn, writes(10))
    conn.set_authorizer(None)

    assert result.status == "success"
    warnings = callbacks.messages("warning")
    assert len(warnings) == 1
    assert warnings[0].startswith(
        "Free space before the ingestion compared with the reserve alone: the size of the earlier rows it "
        "replaces could not be read ("
    )


def test_without_dbstat_below_the_reserve_it_does_not_start(conn, free_space):
    free_space(RESERVE_BYTES - 1)
    deny(conn, sqlite3.SQLITE_READ, "dbstat")
    before = dump(conn)

    result, _ = ingest(conn, writes(10))
    conn.set_authorizer(None)

    assert result.status == "error"
    assert f"Needed (an estimate): {format_size(RESERVE_BYTES)}, made of a reserve of " \
           f"{format_size(RESERVE_BYTES)} only; the size of the earlier rows it replaces could not be read (" \
        in result.error
    assert result.error.endswith(f"Free: {format_size(RESERVE_BYTES - 1)}")
    assert dump(conn) == before


def test_format_size_names_the_exact_bytes():
    assert format_size(268_435_456) == "256.00 MB (268,435,456 bytes)"
    assert format_size(1_500) == "1.46 KB (1,500 bytes)"
    assert format_size(12) == "12 B (12 bytes)"
