"""Files of Firefox Local Storage and IndexedDB, made with the tables Firefox
makes, and values compressed as Firefox compresses them (#233)."""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any, Iterable, Optional

from tests.fixtures.files_not_read import execute

ORIGIN = "https://a.example"


# ------------------------------------------------------------ Snappy

def varint(number: int) -> bytes:
    out = bytearray()
    while number >= 0x80:
        out.append(number & 0x7F | 0x80)
        number >>= 7
    return bytes([*out, number])


def literal(data: bytes) -> bytes:
    """An element that holds the bytes."""
    length = len(data) - 1
    if length < 60:
        return bytes([length << 2]) + data
    width = (length.bit_length() + 7) // 8
    return bytes([(59 + width) << 2]) + length.to_bytes(width, "little") + data


def copy(offset: int, length: int) -> bytes:
    """An element that copies up to 64 bytes from ``offset`` bytes back."""
    return bytes([(length - 1) << 2 | 2]) + offset.to_bytes(2, "little")


def snappy(data: bytes) -> bytes:
    """Compressed without a copy: valid, and as long as the data."""
    return varint(len(data)) + (literal(data) if data else b"")


# ------------------------------------------------------------ Local Storage

def data_sqlite(path: Path, rows: Iterable[tuple] = (), *, origin: Optional[str] = ORIGIN) -> Path:
    """dom/localstorage/ActorsParent.cpp, CreateTables (version 5). A row:
    key, value and, when they are not given, its length in UTF-16, 1 (UTF-8)
    and 0 (not compressed)."""
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE database(origin TEXT NOT NULL, usage INTEGER NOT NULL DEFAULT 0,
            last_vacuum_time INTEGER NOT NULL DEFAULT 0, last_analyze_time INTEGER NOT NULL DEFAULT 0,
            last_vacuum_size INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE data(key TEXT PRIMARY KEY, utf16_length INTEGER, conversion_type INTEGER,
            compression_type INTEGER, last_access_time INTEGER NOT NULL DEFAULT 0, value BLOB NOT NULL);
    """)
    if origin is not None:
        conn.execute("INSERT INTO database(origin) VALUES (?)", (origin,))
    conn.executemany(
        "INSERT INTO data(key, value, utf16_length, conversion_type, compression_type) VALUES (?, ?, ?, ?, ?)",
        [(row[0], row[1], *(row[2:] or (len(row[1]), 1, 0))) for row in rows],
    )
    conn.commit()
    conn.close()
    return path


def data_sqlite_4(path: Path, rows: Iterable[tuple[str, Any, int, int]] = ()) -> Path:
    """The same up to version 4 (Firefox 68 to about 95). A row: key, value
    (a text, or the compressed bytes, which Firefox bound as a text), length
    in UTF-16, compressed."""
    execute(path, """
        CREATE TABLE database(origin TEXT NOT NULL, usage INTEGER NOT NULL DEFAULT 0,
            last_vacuum_time INTEGER NOT NULL DEFAULT 0, last_analyze_time INTEGER NOT NULL DEFAULT 0,
            last_vacuum_size INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE data(key TEXT PRIMARY KEY, value TEXT NOT NULL, utf16Length INTEGER NOT NULL DEFAULT 0,
            compressed INTEGER NOT NULL DEFAULT 0, lastAccessTime INTEGER NOT NULL DEFAULT 0);
    """)
    conn = sqlite3.connect(path)
    conn.executemany(
        "INSERT INTO data(key, value, utf16Length, compressed) VALUES (?, CAST(? AS TEXT), ?, ?)", rows
    )
    conn.commit()
    conn.close()
    return path


def webappsstore(path: Path, rows: Iterable[tuple] = ()) -> Path:
    """dom/storage/StorageDBUpdater.cpp (version 2). A row: key, value and,
    when they are not given, no attributes and the scope of ``ORIGIN``."""
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE webappsstore2 (originAttributes TEXT, originKey TEXT, scope TEXT, key TEXT, value TEXT)"
    )
    conn.executemany(
        "INSERT INTO webappsstore2 (key, value, originAttributes, scope) VALUES (?, ?, ?, ?)",
        [(row[0], row[1], *(row[2:] or ("", "elpmaxe.a.:https:443"))) for row in rows],
    )
    conn.commit()
    conn.close()
    return path


# ------------------------------------------------------------ IndexedDB

def indexeddb(path: Path) -> Path:
    """dom/indexedDB/DBSchema.cpp: one database with one store of three
    records, and one row in each of the index tables."""
    execute(path, """
        CREATE TABLE database(name TEXT PRIMARY KEY, origin TEXT NOT NULL, version INTEGER NOT NULL DEFAULT 0,
            last_vacuum_time INTEGER NOT NULL DEFAULT 0, last_analyze_time INTEGER NOT NULL DEFAULT 0,
            last_vacuum_size INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
        CREATE TABLE object_store(id INTEGER PRIMARY KEY, auto_increment INTEGER NOT NULL DEFAULT 0,
            name TEXT NOT NULL, key_path TEXT);
        CREATE TABLE object_store_index(id INTEGER PRIMARY KEY, object_store_id INTEGER NOT NULL, name TEXT NOT NULL,
            key_path TEXT NOT NULL, unique_index INTEGER NOT NULL, multientry INTEGER NOT NULL, locale TEXT,
            is_auto_locale BOOLEAN NOT NULL DEFAULT 0);
        CREATE TABLE object_data(object_store_id INTEGER NOT NULL, key BLOB NOT NULL, index_data_values BLOB,
            file_ids TEXT, data BLOB NOT NULL);
        CREATE TABLE index_data(index_id INTEGER NOT NULL, value BLOB NOT NULL, object_data_key BLOB NOT NULL,
            object_store_id INTEGER NOT NULL, value_locale BLOB);
        CREATE TABLE unique_index_data(index_id INTEGER NOT NULL, value BLOB NOT NULL, object_store_id INTEGER NOT NULL,
            object_data_key BLOB NOT NULL, value_locale BLOB);
        INSERT INTO database(name, origin, version) VALUES ('mydb', 'https://a.example', 3);
        INSERT INTO object_store(id, name) VALUES (1, 'users');
        INSERT INTO object_store_index VALUES (1, 1, 'by_name', 'name', 0, 0, NULL, 0),
            (2, 1, 'by_mail', 'mail', 1, 0, NULL, 0);
        INSERT INTO object_data(object_store_id, key, data) VALUES (1, X'306B31', CAST('see https://one.test/' AS BLOB)),
            (1, X'306B32', CAST('two' AS BLOB)), (1, X'306B33', CAST('three' AS BLOB));
        INSERT INTO index_data VALUES (1, X'306F626E66', X'306B31', 1, NULL);
        INSERT INTO unique_index_data VALUES (2, X'306E626A6D', 1, X'306B31', NULL);
    """)
    return path
