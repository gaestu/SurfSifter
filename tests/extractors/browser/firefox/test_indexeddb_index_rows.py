"""Firefox Browser Storage reads the rows of the indexes of IndexedDB (#258).

The tables are those of dom/indexedDB/DBSchema.cpp (schema 26) and, for the
older form, SchemaUpgrades.cpp (schema 12). The keys are encoded as in
dom/indexedDB/Key.cpp: a type byte, then each ASCII character plus one.
"""
from __future__ import annotations

import json
import logging
import sqlite3
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from core.database import get_indexeddb_entries
from extractors._shared.unread_parts import UnreadParts
from extractors.browser.firefox.storage import FirefoxStorageExtractor, _parsers
from extractors.browser.firefox.storage._parsers import INDEX_ENCODING_NOTE as NOTE
from extractors.browser.firefox.storage._parsers import read_index_entries
from tests.fixtures.files_not_read import damage_table, execute

TABLES = """
    CREATE TABLE database( name TEXT PRIMARY KEY, origin TEXT NOT NULL, version INTEGER NOT NULL DEFAULT 0
        , last_vacuum_time INTEGER NOT NULL DEFAULT 0, last_analyze_time INTEGER NOT NULL DEFAULT 0
        , last_vacuum_size INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
    CREATE TABLE object_store( id INTEGER PRIMARY KEY, auto_increment INTEGER NOT NULL DEFAULT 0
        , name TEXT NOT NULL, key_path TEXT);
    CREATE TABLE object_store_index( id INTEGER PRIMARY KEY, object_store_id INTEGER NOT NULL, name TEXT NOT NULL
        , key_path TEXT NOT NULL, unique_index INTEGER NOT NULL, multientry INTEGER NOT NULL, locale TEXT
        , is_auto_locale BOOLEAN NOT NULL, FOREIGN KEY (object_store_id) REFERENCES object_store(id) );
    CREATE TABLE object_data( object_store_id INTEGER NOT NULL, key BLOB NOT NULL, index_data_values BLOB DEFAULT NULL
        , file_ids TEXT, data BLOB NOT NULL, PRIMARY KEY (object_store_id, key)
        , FOREIGN KEY (object_store_id) REFERENCES object_store(id) ) WITHOUT ROWID;
    CREATE TABLE index_data( index_id INTEGER NOT NULL, value BLOB NOT NULL, object_data_key BLOB NOT NULL
        , object_store_id INTEGER NOT NULL, value_locale BLOB, PRIMARY KEY (index_id, value, object_data_key)
        , FOREIGN KEY (index_id) REFERENCES object_store_index(id)
        , FOREIGN KEY (object_store_id, object_data_key) REFERENCES object_data(object_store_id, key) ) WITHOUT ROWID;
    CREATE INDEX index_data_value_locale_index ON index_data (index_id, value_locale, object_data_key, value)
        WHERE value_locale IS NOT NULL;
    CREATE TABLE unique_index_data( index_id INTEGER NOT NULL, value BLOB NOT NULL, object_store_id INTEGER NOT NULL
        , object_data_key BLOB NOT NULL, value_locale BLOB, PRIMARY KEY (index_id, value)
        , FOREIGN KEY (index_id) REFERENCES object_store_index(id)
        , FOREIGN KEY (object_store_id, object_data_key) REFERENCES object_data(object_store_id, key) ) WITHOUT ROWID;
    INSERT INTO database (name, origin, version) VALUES ('shop', 'https://a.example', 3);
    INSERT INTO object_store VALUES (1, 0, 'users', 'id');
    INSERT INTO object_store_index VALUES (1, 1, 'by_name', 'name', 0, 0, NULL, 0);
    INSERT INTO object_store_index VALUES (2, 1, 'by_mail', 'mail', 1, 0, NULL, 0);
"""


def encoded(text: str) -> bytes:
    """An ASCII string as Firefox stores it as a key."""
    return b"0" + bytes(ord(character) + 1 for character in text)


ANNA, BERT = encoded("anna"), encoded("bert")


def _file(path: Path, index_rows=(), unique_rows=(), tables: str = TABLES) -> Path:
    conn = sqlite3.connect(path)
    conn.executescript(tables)
    for key in (ANNA, BERT):
        conn.execute("INSERT INTO object_data (object_store_id, key, data) VALUES (1, ?, X'00')", (key,))
    for table, rows in (("index_data", index_rows), ("unique_index_data", unique_rows)):
        conn.executemany(
            f"INSERT INTO {table} (index_id, value, object_data_key, object_store_id) VALUES (?, ?, ?, 1)", rows
        )
    conn.commit()
    conn.close()
    return path


def _read(path: Path, excerpt_size: int = 4096) -> tuple[list, UnreadParts]:
    unread = UnreadParts("Firefox IndexedDB indexes", "x", path)
    return [entry for batch in read_index_entries(path, "run", excerpt_size, unread) for entry in batch], unread


def _ingest(tmp_path: Path, conn, path: Path) -> MagicMock:
    (tmp_path / "manifest.json").write_text(json.dumps({"run_id": "run", "status": "ok", "storage_locations": [{
        "extracted_path": path.name, "copy_status": "ok", "storage_type": "indexeddb", "storage_format": "sqlite",
        "browser": "firefox", "profile": "p", "origin": "https://a.example", "logical_path": "idb/1.sqlite",
        "partition_index": 1,
    }]}))
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = False
    FirefoxStorageExtractor().run_ingestion(
        tmp_path, conn, 1, {"evidence_id": 1, "evidence_label": "evidence"}, callbacks
    )
    return callbacks


def test_the_rows_of_both_tables(tmp_path) -> None:
    path = _file(
        tmp_path / "1.sqlite",
        [(1, encoded("Anna"), ANNA), (1, encoded("Bert"), BERT)], [(2, encoded("a@a.example"), ANNA)],
    )
    entries, unread = _read(path)
    assert [(entry["object_store"], entry["value"], entry["key"], entry["notes"]) for entry in entries] == [
        ("users (index by_name)", "b'0Boob'", "b'0boob'", f"source=index_data; {NOTE}"),
        ("users (index by_name)", "b'0Cfsu'", "b'0cfsu'", f"source=index_data; {NOTE}"),
        ("users (index by_mail)", "b'0bAb/fybnqmf'", "b'0boob'", f"source=unique_index_data; {NOTE}"),
    ]
    assert {(entry["value_type"], entry["run_id"]) for entry in entries} == {("blob", "run")}
    assert entries[0]["value_size"] == 5
    assert not unread


def test_the_rows_are_stored_with_the_key_of_their_record(tmp_path, evidence_db) -> None:
    path = _file(tmp_path / "1.sqlite", [(1, encoded("Anna"), ANNA)], [(2, encoded("a@a.example"), ANNA)])
    callbacks = _ingest(tmp_path, evidence_db, path)

    rows = [tuple(row) for row in evidence_db.execute(
        "SELECT object_store, key, database_id, discovered_by FROM indexeddb_entries ORDER BY id"
    )]
    [database_id, total] = evidence_db.execute("SELECT id, total_entries FROM indexeddb_databases").fetchone()
    writer = ("firefox_browser_storage",)
    assert rows == [
        ("users", "b'0boob'", database_id, *writer), ("users", "b'0cfsu'", database_id, *writer),
        ("users (index by_name)", "b'0boob'", database_id, *writer),
        ("users (index by_mail)", "b'0boob'", database_id, *writer),
    ]
    # The records only: an index row is no further record
    assert total == 2
    callbacks.on_error.assert_not_called()
    # The known columns give no warning
    assert evidence_db.execute("SELECT COUNT(*) FROM extraction_warnings").fetchone()[0] == 0


def test_index_values_give_no_false_addresses(tmp_path, evidence_db) -> None:
    """``?`` is stored as ``@`` and ``-`` as ``.``: searched as text, this
    value would give the address b@gpp.cbs, which is nowhere."""
    value = encoded("a?foo-bar")
    assert b"b@gpp.cbs" in value
    path = _file(tmp_path / "1.sqlite", [(1, value, ANNA), (1, encoded("f" * 70), ANNA)])
    _ingest(tmp_path, evidence_db, path)
    for table in ("emails", "urls", "storage_tokens", "storage_identifiers"):
        assert evidence_db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0, table


def test_the_tables_of_an_older_version(tmp_path) -> None:
    """Schema 12: object_data_id instead of object_store_id, no value_locale."""
    path = tmp_path / "1.sqlite"
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE object_store (id INTEGER PRIMARY KEY, auto_increment INTEGER NOT NULL DEFAULT 0,
            name TEXT NOT NULL, key_path TEXT);
        CREATE TABLE object_store_index (id INTEGER PRIMARY KEY, object_store_id INTEGER NOT NULL, name TEXT NOT NULL,
            key_path TEXT NOT NULL, unique_index INTEGER NOT NULL, multientry INTEGER NOT NULL);
        CREATE TABLE index_data (index_id INTEGER NOT NULL, value BLOB NOT NULL, object_data_key BLOB NOT NULL,
            object_data_id INTEGER NOT NULL, PRIMARY KEY (index_id, value, object_data_key));
        CREATE TABLE unique_index_data (index_id INTEGER NOT NULL, value BLOB NOT NULL, object_data_key BLOB NOT NULL,
            object_data_id INTEGER NOT NULL, PRIMARY KEY (index_id, value, object_data_key));
        INSERT INTO object_store (id, name) VALUES (1, 'users');
        INSERT INTO object_store_index VALUES (1, 1, 'by_name', 'name', 0, 0);
    """)
    conn.execute("INSERT INTO index_data VALUES (1, ?, ?, 9)", (encoded("Anna"), ANNA))
    conn.commit()
    conn.close()
    [entry], unread = _read(path)
    assert (entry["object_store"], entry["key"]) == ("users (index by_name)", "b'0boob'")
    assert not unread


def test_an_index_row_with_an_odd_value_costs_no_other_row(tmp_path, evidence_db, caplog) -> None:
    odd = [2**63 - 1, -1.5, "text", b"\x00\xd8", b"", b"\x00" * 100_000]
    path = _file(tmp_path / "1.sqlite", [(1, value, ANNA) for value in odd] + [(1, encoded("Anna"), ANNA)])
    conn = sqlite3.connect(path)
    # A text that is not UTF-8 (left out and counted), and an index that is
    # not in the list
    conn.execute("INSERT INTO index_data VALUES (1, CAST(X'FF41' AS TEXT), X'FF', 1, NULL)")
    conn.execute("INSERT INTO index_data VALUES ('no number', X'30', 5, 1, NULL)")
    conn.commit()
    conn.close()

    with caplog.at_level(logging.WARNING):
        callbacks = _ingest(tmp_path, evidence_db, path)
    assert "index_data: 1 row(s) not read, the first: ValueError: the text of value is not valid UTF-8" in caplog.text
    rows = [tuple(row) for row in evidence_db.execute(
        "SELECT object_store, key, value, value_size FROM indexeddb_entries WHERE notes LIKE 'source=index_data%'"
    )]
    assert len(rows) == len(odd) + 2
    assert ("users (index by_name)", "b'0boob'", "b'0Boob'", 5) in rows
    assert ("index_no number", "5", "b'0'", 1) in rows
    # Cut to the excerpt, the size is the one of the value
    [(value, size)] = [(row[2], row[3]) for row in rows if row[3] == 100_000]
    assert value == str(b"\x00" * 4096)
    callbacks.on_error.assert_not_called()


def test_a_long_key_is_cut_and_says_so(tmp_path) -> None:
    [entry], _ = _read(_file(tmp_path / "1.sqlite", [(1, b"0a", b"0" + b"b" * 99)]), excerpt_size=10)
    assert entry["key"] == "b'0bbbbbbbbb'"
    assert entry["notes"] == f"source=index_data; {NOTE}; key cut to 10 of 100"


def test_a_long_name_is_not_repeated_in_every_row(tmp_path) -> None:
    """A small file with a name of 100,000 characters gave 200 MB."""
    tables = TABLES.replace("'by_name'", f"'{'n' * 100_000}'")
    entries, _ = _read(_file(tmp_path / "1.sqlite", [(1, encoded("Anna"), ANNA)], tables=tables))
    assert [entry["object_store"] for entry in entries] == [f"users (index {'n' * 256}… (cut, 100000 characters))"]


def test_a_long_id_is_not_repeated_in_every_row(tmp_path) -> None:
    path = _file(tmp_path / "1.sqlite", [("i" * 100_000, encoded("Anna"), ANNA)])
    [entry], _ = _read(path)
    assert entry["object_store"] == f"index_{'i' * 256}… (cut, 100000 characters)"


def test_the_rows_come_in_batches(tmp_path, evidence_db, monkeypatch) -> None:
    monkeypatch.setattr(_parsers, "INDEX_ROWS_PER_BATCH", 3)
    path = _file(tmp_path / "1.sqlite", [(1, encoded(f"n{number}"), ANNA) for number in range(7)])
    batches = list(read_index_entries(path, "run", 4096, UnreadParts("", "", "")))
    assert [len(batch) for batch in batches] == [3, 3, 1]
    _ingest(tmp_path, evidence_db, path)
    assert evidence_db.execute("SELECT COUNT(*) FROM indexeddb_entries").fetchone()[0] == 2 + 7


@pytest.mark.parametrize("damage", ["DROP TABLE index_data", "DROP TABLE object_store_index", "DROP TABLE object_store"])
def test_a_missing_table_leaves_the_others(tmp_path, damage: str) -> None:
    path = _file(tmp_path / "1.sqlite", [(1, encoded("Anna"), ANNA)], [(2, encoded("mail"), ANNA)])
    conn = sqlite3.connect(path)
    conn.execute(damage)
    conn.commit()
    conn.close()
    entries, _ = _read(path)
    assert [entry["object_store"] for entry in entries] == {
        "DROP TABLE index_data": ["users (index by_mail)"],
        "DROP TABLE object_store_index": ["index_1", "index_2"],
        "DROP TABLE object_store": ["object_store_1 (index by_name)", "object_store_1 (index by_mail)"],
    }[damage]


@pytest.mark.parametrize("damage, reason", [
    (lambda path: execute(path, "DROP TABLE index_data; CREATE TABLE index_data (other);"), "no such column: index_id"),
    (lambda path: damage_table(path, "index_data"), "database disk image is malformed"),
], ids=["columns", "damaged"])
def test_an_index_table_that_cannot_be_read_leaves_the_rest(tmp_path, evidence_db, caplog, damage, reason) -> None:
    path = _file(tmp_path / "1.sqlite", [(1, encoded("Anna"), ANNA)], [(2, encoded("mail"), ANNA)])
    damage(path)
    with caplog.at_level(logging.WARNING):
        _ingest(tmp_path, evidence_db, path)
    assert [row[0] for row in evidence_db.execute("SELECT object_store FROM indexeddb_entries ORDER BY id")] == [
        "users", "users", "users (index by_mail)",
    ]
    assert f"index_data not read: the query on index_data failed: {reason}" in caplog.text


def test_the_records_come_before_the_index_rows(tmp_path, evidence_db) -> None:
    """The view loads a limited number of rows for each database. By name,
    the rows of an index of "a" would come before the records of "users"."""
    tables = TABLES.replace("'users'", "'zusers'").replace("VALUES (1, 1, 'by_name'", "VALUES (1, 5, 'by_name'")
    path = _file(tmp_path / "1.sqlite", [(1, encoded(f"n{n}"), ANNA) for n in range(5)], tables=tables)
    _ingest(tmp_path, evidence_db, path)
    [database_id] = evidence_db.execute("SELECT id FROM indexeddb_databases").fetchone()
    first = get_indexeddb_entries(evidence_db, 1, database_id=database_id, limit=2)
    assert {row["object_store"] for row in first} == {"object_store_5 (index by_name)"}
    first = get_indexeddb_entries(evidence_db, 1, database_id=database_id, limit=2, as_written=True)
    assert [row["object_store"] for row in first] == ["zusers", "zusers"]
