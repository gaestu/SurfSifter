"""One ingestion, one transaction: commits held on a connection (issue #155).

Inside an ingestion transaction the commits and rollbacks of the extractor
and of the helpers only close and take back units; nothing reaches the
database file before the transaction commits. Covered here:

- ``HoldingConnection`` (the class of every evidence connection) and
  ``HeldConnectionProxy`` (around a plain ``sqlite3`` connection);
- ``commit()``, ``rollback()``, ``with conn:`` and ``executescript`` while
  commits are held;
- ``write_transaction`` inside a held connection;
- units (``begin_unit`` / ``end_unit``, ``unit``): a state of the connection,
  with and without a hold;
- a transaction SQLite ended on its own is never committed;
- ``IngestionTransaction`` / ``ingestion_transaction``.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from core.database.connection import HeldConnectionProxy, HoldingConnection
from core.database.helpers.transactions import (
    IngestionTransaction,
    commits_held,
    ingestion_transaction,
    unit,
    write_transaction,
)


def _open(path: Path, factory=HoldingConnection) -> sqlite3.Connection:
    conn = sqlite3.connect(path, factory=factory)
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


@pytest.fixture
def db_path(tmp_path) -> Path:
    path = tmp_path / "held.sqlite"
    conn = _open(path)
    conn.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, name TEXT)")
    conn.execute("INSERT INTO item(name) VALUES ('before')")
    conn.commit()
    conn.close()
    return path


@pytest.fixture(params=["holding", "proxy"])
def held(request, db_path):
    """A connection whose commits can be held: the class itself, or the proxy."""
    if request.param == "holding":
        conn = _open(db_path)
        yield conn
        conn.close()
    else:
        plain = sqlite3.connect(db_path)
        yield HeldConnectionProxy(plain)
        plain.close()


def _names(conn) -> list:
    return [row[0] for row in conn.execute("SELECT name FROM item ORDER BY id")]


def _seen_by_another_connection(db_path: Path) -> list:
    other = sqlite3.connect(db_path)
    try:
        return _names(other)
    finally:
        other.close()


# --- without a hold the connection behaves as sqlite3 does -------------------


def test_a_commit_without_a_hold_reaches_the_file(held, db_path):
    assert held.commits_held is False
    held.execute("INSERT INTO item(name) VALUES ('a')")
    held.commit()

    assert _seen_by_another_connection(db_path) == ["before", "a"]


def test_a_rollback_without_a_hold_takes_the_open_transaction_back(held, db_path):
    held.execute("INSERT INTO item(name) VALUES ('a')")
    held.rollback()

    assert _names(held) == ["before"]


# --- held commits -------------------------------------------------------------


def test_a_held_commit_does_not_reach_the_file(held, db_path):
    held.begin_commit_hold()
    held.execute("INSERT INTO item(name) VALUES ('a')")
    held.commit()

    assert held.commits_held is True
    assert _names(held) == ["before", "a"]
    assert _seen_by_another_connection(db_path) == ["before"]

    held.end_commit_hold(commit=True)

    assert held.commits_held is False
    assert _seen_by_another_connection(db_path) == ["before", "a"]


def test_ending_the_hold_with_a_rollback_takes_committed_units_back(held, db_path):
    held.begin_commit_hold()
    held.execute("INSERT INTO item(name) VALUES ('a')")
    held.commit()
    held.execute("INSERT INTO item(name) VALUES ('b')")
    held.commit()

    held.end_commit_hold(commit=False)

    assert _names(held) == ["before"]
    assert _seen_by_another_connection(db_path) == ["before"]


def test_a_held_rollback_goes_back_to_the_last_commit_only(held):
    """A file that fails is taken back; the files committed before it stay."""
    held.begin_commit_hold()
    held.execute("INSERT INTO item(name) VALUES ('file 1')")
    held.commit()
    held.execute("INSERT INTO item(name) VALUES ('file 2, half')")
    held.rollback()
    held.execute("INSERT INTO item(name) VALUES ('file 3')")
    held.commit()
    held.end_commit_hold(commit=True)

    assert _names(held) == ["before", "file 1", "file 3"]


def test_with_block_commits_and_rolls_back_a_unit_while_held(held, db_path):
    held.begin_commit_hold()
    with held:
        held.execute("INSERT INTO item(name) VALUES ('kept')")
    with pytest.raises(RuntimeError):
        with held:
            held.execute("INSERT INTO item(name) VALUES ('taken back')")
            raise RuntimeError("the file is damaged")

    assert _names(held) == ["before", "kept"]
    assert _seen_by_another_connection(db_path) == ["before"]

    held.end_commit_hold(commit=False)
    assert _names(held) == ["before"]


def test_schema_changes_are_part_of_the_held_transaction(held, db_path):
    held.begin_commit_hold()
    held.execute("CREATE INDEX idx_item_name ON item(name)")
    held.execute("ALTER TABLE item ADD COLUMN note TEXT")
    held.commit()
    held.end_commit_hold(commit=False)

    columns = [row[1] for row in held.execute("PRAGMA table_info(item)")]
    indexes = [row[1] for row in held.execute("PRAGMA index_list(item)")]
    assert columns == ["id", "name"]
    assert indexes == []


def test_executescript_is_refused_while_commits_are_held(held):
    """It would commit the open transaction behind the hold."""
    held.begin_commit_hold()
    with pytest.raises(sqlite3.ProgrammingError, match="executescript"):
        held.executescript("INSERT INTO item(name) VALUES ('a');")
    held.end_commit_hold(commit=False)

    held.executescript("INSERT INTO item(name) VALUES ('after');")
    assert _names(held) == ["before", "after"]


def test_a_second_hold_on_the_same_connection_is_refused(held):
    held.begin_commit_hold()
    with pytest.raises(sqlite3.ProgrammingError):
        held.begin_commit_hold()
    held.end_commit_hold(commit=False)


def test_the_hold_takes_the_write_lock_at_once(held, db_path):
    """BEGIN IMMEDIATE: a second writer is refused from the start, not at the first insert."""
    held.begin_commit_hold()
    other = sqlite3.connect(db_path, timeout=0.1)
    try:
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            other.execute("INSERT INTO item(name) VALUES ('other writer')")
        # Reads are not held up and see the rows as they were
        assert _names(other) == ["before"]
    finally:
        other.close()
        held.end_commit_hold(commit=False)


# --- write_transaction inside a held connection ------------------------------


def test_write_transaction_is_a_unit_of_the_held_transaction(held, db_path):
    held.begin_commit_hold()
    with write_transaction(held):
        held.execute("INSERT INTO item(name) VALUES ('kept')")
    with pytest.raises(RuntimeError):
        with write_transaction(held):
            held.execute("INSERT INTO item(name) VALUES ('taken back')")
            raise RuntimeError("no")

    assert _names(held) == ["before", "kept"]
    assert _seen_by_another_connection(db_path) == ["before"]
    held.end_commit_hold(commit=True)
    assert _seen_by_another_connection(db_path) == ["before", "kept"]


def test_write_transaction_commits_on_a_connection_without_a_hold(held, db_path):
    with write_transaction(held):
        held.execute("INSERT INTO item(name) VALUES ('a')")

    assert _seen_by_another_connection(db_path) == ["before", "a"]


# --- units: a state of the connection ---------------------------------------


def _insert_and_commit(conn, name: str) -> None:
    """What a helper does: write and commit on the connection it was given."""
    conn.execute("INSERT INTO item(name) VALUES (?)", (name,))
    conn.commit()


def test_a_commit_inside_a_unit_does_not_reach_the_file(held, db_path):
    with unit(held) as conn:
        assert conn is held
        assert held.in_unit
        _insert_and_commit(held, "a")
        assert _seen_by_another_connection(db_path) == ["before"]

    assert not held.in_unit
    assert _seen_by_another_connection(db_path) == ["before", "a"]


def test_an_error_takes_back_what_the_helpers_of_the_unit_committed(held, db_path):
    with pytest.raises(RuntimeError):
        with unit(held):
            _insert_and_commit(held, "a")
            _insert_and_commit(held, "b")
            raise RuntimeError("no")

    assert not held.in_unit
    assert _names(held) == ["before"]
    assert _seen_by_another_connection(db_path) == ["before"]


def test_writes_made_before_a_unit_are_not_part_of_it(held, db_path):
    held.execute("INSERT INTO item(name) VALUES ('earlier')")
    with pytest.raises(RuntimeError):
        with unit(held):
            _insert_and_commit(held, "a")
            raise RuntimeError("no")

    assert _seen_by_another_connection(db_path) == ["before", "earlier"]


def test_a_rollback_inside_a_unit_goes_back_to_its_start(held):
    held.execute("INSERT INTO item(name) VALUES ('earlier')")
    with unit(held):
        _insert_and_commit(held, "a")
        held.rollback()
        _insert_and_commit(held, "b")

    assert _names(held) == ["before", "earlier", "b"]


def test_units_nest(held, db_path):
    with unit(held):
        _insert_and_commit(held, "outer")
        with pytest.raises(RuntimeError):
            with unit(held):
                _insert_and_commit(held, "inner taken back")
                raise RuntimeError("no")
        with unit(held):
            _insert_and_commit(held, "inner kept")
        assert held.in_unit
        assert _seen_by_another_connection(db_path) == ["before"]

    assert _seen_by_another_connection(db_path) == ["before", "outer", "inner kept"]


def test_an_outer_error_takes_back_a_kept_inner_unit(held, db_path):
    with pytest.raises(RuntimeError):
        with unit(held):
            with unit(held):
                _insert_and_commit(held, "inner")
            raise RuntimeError("no")

    assert _seen_by_another_connection(db_path) == ["before"]
    assert _names(held) == ["before"]


def test_a_unit_inside_a_hold_is_a_unit_of_the_held_transaction(held, db_path):
    held.begin_commit_hold()
    with unit(held):
        _insert_and_commit(held, "kept")
    with pytest.raises(RuntimeError):
        with unit(held):
            _insert_and_commit(held, "taken back")
            raise RuntimeError("no")
    # the kept unit is closed: a rollback of the caller does not reach it
    held.rollback()

    assert _names(held) == ["before", "kept"]
    assert _seen_by_another_connection(db_path) == ["before"]
    held.end_commit_hold(commit=False)
    assert _names(held) == ["before"]


def test_write_transaction_inside_a_unit_is_a_unit(held, db_path):
    with unit(held):
        _insert_and_commit(held, "a")
        with pytest.raises(RuntimeError):
            with write_transaction(held):
                held.execute("INSERT INTO item(name) VALUES ('taken back')")
                raise RuntimeError("no")
        with write_transaction(held):
            held.execute("INSERT INTO item(name) VALUES ('b')")
        assert _seen_by_another_connection(db_path) == ["before"]

    assert _seen_by_another_connection(db_path) == ["before", "a", "b"]


def test_with_block_inside_a_unit_commits_nothing_and_rolls_back_to_its_start(held, db_path):
    with unit(held):
        with held:
            held.execute("INSERT INTO item(name) VALUES ('a')")
        assert _seen_by_another_connection(db_path) == ["before"]
        with pytest.raises(RuntimeError):
            with held:
                held.execute("INSERT INTO item(name) VALUES ('b')")
                raise RuntimeError("no")
        # the rollback of the with block went back to the start of the unit
        assert _names(held) == ["before"]


def test_executescript_is_refused_inside_a_unit(held):
    with unit(held):
        with pytest.raises(sqlite3.ProgrammingError):
            held.executescript("INSERT INTO item(name) VALUES ('a');")


def test_end_unit_without_a_unit_is_refused(held):
    with pytest.raises(sqlite3.ProgrammingError):
        held.end_unit(keep=True)


def test_ending_the_hold_closes_the_units_left_open(held):
    held.begin_commit_hold()
    held.begin_unit()
    held.execute("INSERT INTO item(name) VALUES ('a')")
    held.end_commit_hold(commit=False)

    assert not held.in_unit
    assert _names(held) == ["before"]
    _insert_and_commit(held, "after")
    assert _names(held) == ["before", "after"]


def test_unit_on_a_plain_connection_holds_what_is_written_through_it(db_path):
    plain = sqlite3.connect(db_path)
    try:
        with pytest.raises(RuntimeError):
            with unit(plain) as conn:
                _insert_and_commit(conn, "a")
                raise RuntimeError("no")
        assert _names(plain) == ["before"]

        with unit(plain) as conn:
            _insert_and_commit(conn, "b")
            assert _seen_by_another_connection(db_path) == ["before"]
            with pytest.raises(sqlite3.ProgrammingError):
                conn.executescript("SELECT 1;")
        assert _seen_by_another_connection(db_path) == ["before", "b"]
    finally:
        plain.close()


# --- a transaction the database ended on its own ----------------------------


def _lose_the_transaction(held) -> None:
    """What SQLite does on a full disk or an I/O error: the transaction and
    all its savepoints are gone, and the next write opens a new one."""
    held._raw_rollback()


def test_a_lost_transaction_is_never_committed(held, db_path):
    held.begin_commit_hold()
    held.execute("INSERT INTO item(name) VALUES ('first half')")
    _lose_the_transaction(held)
    # the ingestion goes on and writes its second half into a new transaction
    held.execute("INSERT INTO item(name) VALUES ('second half')")

    with pytest.raises(sqlite3.OperationalError, match="no longer open"):
        held.end_commit_hold(commit=True)

    assert not held.commits_held
    assert _names(held) == ["before"]
    assert _seen_by_another_connection(db_path) == ["before"]


def test_a_commit_on_a_lost_transaction_is_an_error(held):
    held.begin_commit_hold()
    _lose_the_transaction(held)

    with pytest.raises(sqlite3.OperationalError, match="no longer open"):
        held.commit()
    with pytest.raises(sqlite3.OperationalError, match="no longer open"):
        held.rollback()
    held.end_commit_hold(commit=False)


def test_a_unit_is_not_opened_on_a_lost_transaction(held, db_path):
    """A savepoint outside a transaction opens a new one, and its release
    would commit: the second half of an ingestion would reach the file."""
    held.begin_commit_hold()
    held.execute("INSERT INTO item(name) VALUES ('first half')")
    with pytest.raises(sqlite3.OperationalError, match="no longer open"):
        with unit(held):
            _lose_the_transaction(held)
            # an error of the database was swallowed; the code goes on
            with write_transaction(held):
                held.execute("INSERT INTO item(name) VALUES ('second half')")

    assert _seen_by_another_connection(db_path) == ["before"]
    with pytest.raises(sqlite3.OperationalError, match="no longer open"):
        held.end_commit_hold(commit=True)
    assert _names(held) == ["before"]


def test_a_nested_unit_is_not_opened_on_a_lost_transaction_without_a_hold(held, db_path):
    held.begin_unit()
    held.execute("INSERT INTO item(name) VALUES ('first half')")
    _lose_the_transaction(held)
    with pytest.raises(sqlite3.OperationalError, match="no longer open"):
        held.begin_unit()

    assert _seen_by_another_connection(db_path) == ["before"]


def test_a_unit_that_ends_on_a_lost_transaction_keeps_nothing(held, db_path):
    """Without a hold: the database ended the transaction inside a unit and
    the code wrote on. Neither half reaches the file."""
    with pytest.raises(sqlite3.OperationalError, match="no longer open"):
        with unit(held):
            held.execute("INSERT INTO item(name) VALUES ('first half')")
            _lose_the_transaction(held)
            held.execute("INSERT INTO item(name) VALUES ('second half')")

    assert not held.in_unit
    assert _names(held) == ["before"]
    assert _seen_by_another_connection(db_path) == ["before"]


def test_a_rollback_in_a_unit_on_a_lost_transaction_is_an_error(held):
    held.begin_unit()
    _lose_the_transaction(held)

    with pytest.raises(sqlite3.OperationalError, match="no longer open"):
        held.rollback()


def test_an_ingestion_transaction_cannot_start_inside_a_unit(held, db_path):
    """Its first step commits what is open on the connection: the unit
    could no longer be taken back."""
    with pytest.raises(RuntimeError, match="stop"):
        with unit(held):
            held.execute("INSERT INTO item(name) VALUES ('of the unit')")
            with pytest.raises(sqlite3.ProgrammingError, match="inside a unit"):
                held.begin_commit_hold()
            assert held.in_unit and not held.commits_held
            raise RuntimeError("stop")

    assert _seen_by_another_connection(db_path) == ["before"]


def test_a_failed_commit_at_the_end_of_a_with_block_is_rolled_back(held):
    held.begin_commit_hold()
    with pytest.raises(sqlite3.OperationalError):
        with held:
            held.execute("INSERT INTO item(name) VALUES ('a')")
            _lose_the_transaction(held)
    held.end_commit_hold(commit=False)

    assert _names(held) == ["before"]


def test_ingestion_transaction_does_not_commit_a_lost_transaction(db_path):
    conn = _open(db_path)
    try:
        with pytest.raises(sqlite3.OperationalError, match="no longer open"):
            with ingestion_transaction(conn) as transaction:
                transaction.conn.execute("INSERT INTO item(name) VALUES ('first half')")
                _lose_the_transaction(transaction.conn)
                transaction.conn.execute("INSERT INTO item(name) VALUES ('second half')")
        assert _seen_by_another_connection(db_path) == ["before"]
    finally:
        conn.close()


# --- IngestionTransaction ------------------------------------------------------


def test_ingestion_transaction_commits_when_the_block_ends(db_path):
    conn = _open(db_path)
    with ingestion_transaction(conn) as transaction:
        assert commits_held(transaction.conn) is True
        transaction.conn.execute("INSERT INTO item(name) VALUES ('a')")
        transaction.conn.commit()
        assert _seen_by_another_connection(db_path) == ["before"]

    assert commits_held(conn) is False
    assert _seen_by_another_connection(db_path) == ["before", "a"]
    conn.close()


def test_ingestion_transaction_rolls_everything_back_on_an_error(db_path):
    conn = _open(db_path)
    with pytest.raises(RuntimeError):
        with ingestion_transaction(conn) as transaction:
            transaction.conn.execute("INSERT INTO item(name) VALUES ('a')")
            transaction.conn.commit()
            transaction.conn.execute("INSERT INTO item(name) VALUES ('b')")
            raise RuntimeError("stop")

    assert _names(conn) == ["before"]
    assert commits_held(conn) is False
    conn.close()


def test_ingestion_transaction_wraps_a_plain_connection(db_path):
    """A plain sqlite3 connection (tests, tools) gets the same behaviour through the proxy."""
    plain = sqlite3.connect(db_path)
    transaction = IngestionTransaction(plain)
    assert isinstance(transaction.conn, HeldConnectionProxy)

    transaction.begin()
    transaction.conn.execute("INSERT INTO item(name) VALUES ('a')")
    transaction.conn.commit()
    assert transaction.open is True
    assert _seen_by_another_connection(db_path) == ["before"]
    transaction.rollback()

    assert transaction.open is False
    assert _names(plain) == ["before"]
    plain.close()


def test_ingestion_transaction_passes_a_stand_in_through(db_path):
    """Something that is no connection (a mock in a test) is used as it is, nothing held."""
    stand_in = object()
    transaction = IngestionTransaction(stand_in)

    assert transaction.conn is stand_in
    transaction.begin()
    assert commits_held(transaction.conn) is False
    transaction.commit()


def test_evidence_connections_can_hold_commits(case_context):
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        assert isinstance(conn, HoldingConnection)
        assert commits_held(conn) is False
    finally:
        conn.close()
