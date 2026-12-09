"""
Database connection and migration utilities.

This module provides:
- init_db: Open/create database with migrations
- migrate: Execute pending SQL migrations
- SQLite type adapters for JSON, Path
- HoldingConnection: the connection class of the case and evidence
  databases; its commits can be held inside one outer transaction (#155)

Extracted from db.py during database refactor.
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Optional, Set

from core.logging import get_logger

LOGGER = get_logger("core.database.connection")

# =============================================================================
# SQLite Type Adapters
# =============================================================================

def _adapt_json_value(value: Any) -> str:
    """Convert dict/list to JSON string for SQLite storage."""
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


# Register adapters globally for sqlite3
# This allows insert helpers/extractors to pass JSON-like Python values safely.
# Prevents sqlite3.ProgrammingError: "type 'dict' is not supported"
sqlite3.register_adapter(dict, _adapt_json_value)
sqlite3.register_adapter(list, _adapt_json_value)
sqlite3.register_adapter(Path, lambda p: str(p))


# =============================================================================
# Commits held inside one outer transaction (issue #155)
# =============================================================================

# Savepoint that stands for "the last commit" while commits are held
_HELD_UNIT = "held_commit_unit"

# Savepoints of the units opened with begin_unit(), numbered by their depth
_UNIT_PREFIX = "write_unit_"

_TRANSACTION_LOST = (
    "the transaction is no longer open: the database ended it "
    "(disk full, I/O error or interrupt). Nothing of it is kept"
)

_SCRIPT_REFUSED = (
    "executescript() commits the open transaction and cannot be used "
    "while the commits of an ingestion are held or inside a unit"
)


class _CommitHoldMixin:
    """
    Holds the commits of a connection inside one outer transaction.

    An ingestion is one transaction (#155), and the helpers and extractors
    it calls commit and roll back on their own in about a hundred places.
    While commits are held, these calls keep their meaning for the caller
    and nothing reaches the database file:

    - ``commit()`` releases the savepoint of the current unit and opens the
      next one: what was written so far can no longer be taken back by a
      later ``rollback()`` of the caller, but it is still part of the outer
      transaction;
    - ``rollback()`` goes back to the start of the current unit;
    - ``executescript()`` is refused: SQLite's Python module commits the
      open transaction before it runs a script.

    ``begin_commit_hold()`` opens the outer transaction and
    ``end_commit_hold()`` commits it or rolls all of it back. Use them
    through ``core.database.helpers.transactions.ingestion_transaction``.

    A unit (``begin_unit()`` / ``end_unit()``, used through
    ``core.database.helpers.transactions.unit``) keeps writes together that
    several committing helpers make: until it ends, ``commit()`` does
    nothing and ``rollback()`` goes back to its start. The unit is a state
    of the connection, so this holds for every commit on the connection,
    whoever calls it. Units nest. They work with and without a hold.
    """

    # The four calls on the connection itself, past the methods below
    def _raw_execute(self, sql: str) -> Any:
        raise NotImplementedError

    def _raw_commit(self) -> None:
        raise NotImplementedError

    def _raw_rollback(self) -> None:
        raise NotImplementedError

    def _raw_in_transaction(self) -> bool:
        raise NotImplementedError

    def _raw_executescript(self, sql_script: str) -> Any:
        raise NotImplementedError

    def _set_commits_held(self, held: bool) -> None:
        raise NotImplementedError

    def _unit_names(self) -> list:
        """The savepoints of the open units, the innermost last."""
        raise NotImplementedError

    @property
    def commits_held(self) -> bool:
        """Whether an outer transaction holds the commits of this connection."""
        raise NotImplementedError

    @property
    def in_unit(self) -> bool:
        """Whether a unit is open on this connection."""
        return bool(self._unit_names())

    def begin_unit(self) -> None:
        """Open a unit.

        Writes made before the outermost unit are committed first (while
        commits are held: their unit is closed); they are not part of it.
        """
        units = self._unit_names()
        if not units:
            self.commit()
        if (units or self.commits_held) and not self._raw_in_transaction():
            # The database ended the transaction the unit would be part of.
            # A savepoint would now open a new transaction, and releasing
            # it would commit what is written from here on
            raise sqlite3.OperationalError(_TRANSACTION_LOST)
        name = f"{_UNIT_PREFIX}{len(units) + 1}"
        self._raw_execute(f"SAVEPOINT {name}")
        units.append(name)

    def end_unit(self, *, keep: bool) -> None:
        """Close the innermost unit and keep its writes or take them back.

        The writes of the outermost unit are committed when it is kept
        (while commits are held: they become a closed unit of the outer
        transaction). An error of the database here is raised: the caller
        cannot know what was kept.
        """
        units = self._unit_names()
        if not units:
            raise sqlite3.ProgrammingError("no unit is open on this connection")
        name = units.pop()
        if not keep:
            self._unit_statement(f"ROLLBACK TO {name}")
        self._unit_statement(f"RELEASE {name}")
        if keep and not units:
            self.commit()

    def _unit_statement(self, sql: str) -> None:
        """Run a statement on the savepoint of a unit.

        The savepoint is gone when the database ended the transaction on its
        own. What was written since then is in a new transaction that holds
        only a part of the work: it is taken back (while commits are held,
        when the hold ends) and the error says what happened.
        """
        try:
            self._raw_execute(sql)
        except sqlite3.OperationalError as exc:
            if "no such savepoint" not in str(exc).lower():
                raise
            if not self.commits_held:
                try:
                    self._raw_rollback()
                except Exception as rollback_error:
                    LOGGER.error("Rollback of a lost transaction failed: %s", rollback_error)
            raise sqlite3.OperationalError(f"{_TRANSACTION_LOST} ({exc})") from exc

    def begin_commit_hold(self) -> None:
        """Open the outer transaction (``BEGIN IMMEDIATE``) and the first unit.

        Writes left open on the connection are committed first: they are not
        part of the outer transaction. ``BEGIN IMMEDIATE`` takes the write
        lock at once, so a locked database fails before anything is changed.
        """
        if self.commits_held:
            raise sqlite3.ProgrammingError("commits are already held on this connection")
        if self._unit_names():
            # Its first step commits what is open: the unit could no longer
            # be taken back
            raise sqlite3.ProgrammingError(
                "an ingestion transaction cannot start inside a unit on this connection"
            )
        if self._raw_in_transaction():
            self._raw_commit()
        self._raw_execute("BEGIN IMMEDIATE")
        try:
            self._raw_execute(f"SAVEPOINT {_HELD_UNIT}")
        except BaseException:
            self._raw_rollback()
            raise
        self._set_commits_held(True)

    def end_commit_hold(self, *, commit: bool) -> None:
        """Stop holding and commit or roll back the outer transaction.

        The hold ends first, so after a failed ``COMMIT`` the connection's
        ``rollback()`` is a real one again. A failed ``COMMIT`` is rolled
        back here and raised.
        """
        if not self.commits_held:
            raise sqlite3.ProgrammingError("no commits are held on this connection")
        self._set_commits_held(False)
        del self._unit_names()[:]
        if not commit:
            self._raw_rollback()
            return
        # SQLite ends a transaction on its own on some errors (disk full,
        # I/O error, interrupt). Writes made after that are in a new
        # transaction that holds only a part of the ingestion: never commit
        # it. The savepoint of the hold is gone then, so releasing it tells.
        try:
            if not self._raw_in_transaction():
                raise sqlite3.OperationalError("no transaction is open")
            self._raw_execute(f"RELEASE {_HELD_UNIT}")
        except sqlite3.Error as exc:
            try:
                self._raw_rollback()
            except Exception as rollback_error:
                LOGGER.error("Rollback of a lost transaction failed: %s", rollback_error)
            raise sqlite3.OperationalError(f"{_TRANSACTION_LOST} ({exc})") from exc
        try:
            self._raw_commit()
        except BaseException:
            try:
                self._raw_rollback()
            except Exception as rollback_error:
                LOGGER.error("Rollback after a failed commit failed: %s", rollback_error)
            raise

    def commit(self) -> None:
        if self._unit_names():
            # Inside a unit: it is kept or taken back as a whole
            return
        if self.commits_held:
            if not self._raw_in_transaction():
                raise sqlite3.OperationalError(_TRANSACTION_LOST)
            self._raw_execute(f"RELEASE {_HELD_UNIT}")
            self._raw_execute(f"SAVEPOINT {_HELD_UNIT}")
            return
        self._raw_commit()

    def rollback(self) -> None:
        units = self._unit_names()
        if units:
            self._unit_statement(f"ROLLBACK TO {units[-1]}")
            return
        if self.commits_held:
            if not self._raw_in_transaction():
                raise sqlite3.OperationalError(_TRANSACTION_LOST)
            self._raw_execute(f"ROLLBACK TO {_HELD_UNIT}")
            return
        self._raw_rollback()

    # The context manager of sqlite3.Connection calls the C functions for
    # commit and rollback directly, not the methods above.
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> Literal[False]:
        if exc_type is not None:
            self.rollback()
            return False
        try:
            self.commit()
        except BaseException:
            # As sqlite3.Connection does: a commit that fails is rolled back
            try:
                self.rollback()
            except Exception as rollback_error:
                LOGGER.error("Rollback after a failed commit failed: %s", rollback_error)
            raise
        return False

    def executescript(self, sql_script: str) -> Any:
        if self.commits_held or self._unit_names():
            raise sqlite3.ProgrammingError(_SCRIPT_REFUSED)
        return self._raw_executescript(sql_script)


class HoldingConnection(_CommitHoldMixin, sqlite3.Connection):
    """
    The connection class of the case and evidence databases.

    It behaves like ``sqlite3.Connection`` until its commits are held (see
    ``_CommitHoldMixin``). The hold is a state of the connection itself, so
    it also covers code that got the connection on another way than as an
    argument (the statistics get it from the database manager).
    """

    _commits_held = False
    _units: Optional[list[str]] = None

    def _unit_names(self) -> list:
        if self._units is None:
            self._units = []
        return self._units

    def _raw_execute(self, sql: str) -> Any:
        return sqlite3.Connection.execute(self, sql)

    def _raw_commit(self) -> None:
        sqlite3.Connection.commit(self)

    def _raw_rollback(self) -> None:
        sqlite3.Connection.rollback(self)

    def _raw_in_transaction(self) -> bool:
        return self.in_transaction

    def _raw_executescript(self, sql_script: str) -> Any:
        return sqlite3.Connection.executescript(self, sql_script)

    def _set_commits_held(self, held: bool) -> None:
        self._commits_held = held

    @property
    def commits_held(self) -> bool:
        return self._commits_held


class HeldConnectionProxy(_CommitHoldMixin):
    """
    A plain ``sqlite3.Connection`` whose commits can be held.

    For a connection that was not opened as a ``HoldingConnection`` (a test
    that opens its own database). It passes everything on to the connection.
    It holds only what is called on the proxy itself, which is why the
    application opens its databases as ``HoldingConnection``.
    """

    def __init__(self, conn: sqlite3.Connection) -> None:
        object.__setattr__(self, "_conn", conn)
        object.__setattr__(self, "_held", False)
        object.__setattr__(self, "_units", [])

    def _unit_names(self) -> list:
        return self._units

    def _raw_execute(self, sql: str) -> Any:
        return self._conn.execute(sql)

    def _raw_commit(self) -> None:
        self._conn.commit()

    def _raw_rollback(self) -> None:
        self._conn.rollback()

    def _raw_in_transaction(self) -> bool:
        return self._conn.in_transaction

    def _raw_executescript(self, sql_script: str) -> Any:
        return self._conn.executescript(sql_script)

    def _set_commits_held(self, held: bool) -> None:
        object.__setattr__(self, "_held", held)

    @property
    def commits_held(self) -> bool:
        return self._held

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    def __setattr__(self, name: str, value: Any) -> None:
        # row_factory, text_factory and the like belong to the connection
        setattr(self._conn, name, value)


# =============================================================================
# Database Initialization
# =============================================================================

def init_db(case_folder: Path, db_path: Path) -> sqlite3.Connection:
    """
    Open (or create) the SQLite database for a case and run migrations.

    Args:
        case_folder: The case folder directory
        db_path: Explicit path to the database file

    Returns:
        SQLite connection with migrations applied
    """
    case_folder.mkdir(parents=True, exist_ok=True)
    LOGGER.debug("Opening case database at %s", db_path)
    # Allow safe close from cleanup threads while DatabaseManager still keeps one
    # connection per thread/path cache entry.
    conn = sqlite3.connect(db_path, check_same_thread=False, factory=HoldingConnection)
    try:
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 10000;")  # Wait up to 10s for locks
        conn.row_factory = sqlite3.Row
        migrate(conn)
    except BaseException:
        # Do not leak the connection of a database that failed to open
        try:
            conn.close()
        except Exception:
            pass
        raise
    return conn


# =============================================================================
# Migration System
# =============================================================================

def migrate(conn: sqlite3.Connection, migrations_dir: Optional[Path] = None) -> None:
    """Execute pending SQL migrations."""
    if migrations_dir is None:
        migrations_dir = Path(__file__).resolve().parent / "migrations"
    _ensure_schema_table(conn)
    applied_versions = _fetch_applied_versions(conn)

    for migration_path in sorted(migrations_dir.glob("*.sql")):
        version = _extract_version(migration_path.name)
        if version in applied_versions:
            continue
        LOGGER.info("Applying migration %s", migration_path.name)
        try:
            with conn:
                sql = migration_path.read_text(encoding="utf-8")
                conn.executescript(sql)
                conn.execute(
                    "INSERT INTO schema_version(version, applied_at_utc) VALUES (?, ?)",
                    (version, _utc_now()),
                )
        except sqlite3.DatabaseError as exc:
            LOGGER.exception("Migration %s failed", migration_path.name)
            raise RuntimeError(f"Failed to apply migration {migration_path}") from exc


def _ensure_schema_table(conn: sqlite3.Connection) -> None:
    """Create schema_version table if it doesn't exist."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_version (
            version INTEGER PRIMARY KEY,
            applied_at_utc TEXT NOT NULL
        );
        """
    )


def _fetch_applied_versions(conn: sqlite3.Connection) -> Set[int]:
    """Get set of already-applied migration versions."""
    rows = conn.execute("SELECT version FROM schema_version;").fetchall()
    return {int(row[0]) for row in rows}


def _extract_version(filename: str) -> int:
    """Extract version number from migration filename (e.g., '0001_foo.sql' -> 1)."""
    prefix = filename.split("_", 1)[0]
    return int(prefix)


def _utc_now() -> str:
    """Return current UTC timestamp in ISO 8601 format."""
    return datetime.now(tz=timezone.utc).replace(microsecond=0).isoformat()

